use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, RecordBatch, StringArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use chrono::{DateTime, SecondsFormat, Utc};
use fs2::FileExt;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::properties::WriterProperties;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

mod stock_basis_actions;
pub(crate) mod stock_receipts;
pub mod vintage;
pub(crate) mod stock_share_units;
pub(crate) use stock_basis_actions::{StockBasisRow, read_stock_basis_rows, read_stock_basis_rows_with_cancellation, for_each_cancellable_batch, append_stock_basis_batch, first_dividend_settlement_session, require_stock_action_coverage};
mod contracts;
pub use contracts::*;
mod atomic_ingress;
pub(crate) use atomic_ingress::{prepare_stock_ingress, seal_market_data_bundle_v3_atomic_ingress_with_cancellation};
pub use atomic_ingress::{
    seal_market_data_bundle_v3_atomic_ingress,
    validate_market_data_bundle_v3_atomic_ingress_request,
};
mod eligibility;
pub(crate) use eligibility::{parse_pt_seconds_ns, reference_is_fresh};
use eligibility::*;
mod ingress_validation;
use ingress_validation::*;
pub(crate) use ingress_validation::read_verified_session_window_authority;
pub use ingress_validation::{
    materialize_execution_timeline_from_ingress, validate_reference_ingress_artifact,
};
mod manifest_validation;
pub(crate) use manifest_validation::{table_behavior_fields, validate_nfc};
use manifest_validation::*;
mod recovery;
use recovery::*;
mod replay;
pub use replay::replay_market_data_bundle_v3;
pub(crate) use replay::{replay_market_data_bundle_v3_with_consumer, replay_market_data_bundle_v3_with_cancellation};
pub(crate) use replay::{cash_batch_source_fingerprint, verify_cash_batch_source_fingerprint};
use replay::*;
pub(crate) use replay::{cash_v3_price_matches_parent, exact_fractional_sixtyfourth_atoms};
mod seal;
pub use seal::seal_market_data_bundle_v3;
pub(crate) use seal::{read_sealed_manifest, seal_market_data_bundle_v3_with_cancellation};
use seal::*;
mod table_validation;
use std::time::{SystemTime, UNIX_EPOCH};
use table_validation::*;
use tempfile::Builder as TempDirBuilder;
use unicode_normalization::UnicodeNormalization;

use crate::engine_request::{
    parse_external_feature_max_age_ns, BarAvailabilityPolicyV1, BarIntervalBoundaryV1,
    BarPriceBasisV1, BarSessionScopeV1, BarTimestampConventionV1,
    EXTERNAL_FEATURE_ORDER_CUTOFF_COMPARISON,
};
use crate::market_data_logical_hash::{
    bool_value, field_index, float_value, hash_logical_row, start_logical_row_hash, string_value,
    timestamp_value,
};
pub(crate) use crate::market_data_logical_hash::{
    logical_record_batch_hash, LogicalRecordBatchHasher,
};

pub const MARKET_DATA_BUNDLE_V3_SCHEMA_VERSION: &str = "market_data_bundle.v3";
pub const MARKET_DATA_BUNDLE_V3_CONTRACT_ID: &str = "lo2cin4bt.market_data_bundle.v3";
pub(crate) const LOGICAL_ROW_DOMAIN: &[u8] = b"lo2cin4bt.arrow-logical-row-sha256.v1\0";
pub(crate) const LOGICAL_ROW_HASH_ALGORITHM: &str = "arrow-logical-row-sha256.v1";
const MAX_REFERENCE_STREAMS: usize = 128;
const MAX_TABLES: usize = 512;
const MAX_FIELDS_PER_TABLE: usize = 128;
pub(crate) const MAX_TEXT_BYTES: usize = 4096;
const MAX_ROWS_PER_TABLE: usize = 100_000_000;
pub(crate) const MAX_BATCH_ROWS: usize = 8_192;
// Aggregate handoff descriptors/session windows are not decoded in one
// Arrow batch. Keep their budget independent from the per-connector batch
// ceiling so long multi-market bundles remain bounded but valid.
const MAX_ATOMIC_HANDOFF_ROWS: usize = 65_536; // Two bounded parent metadata families; batch/bytes guards are separate.
const MAX_ROW_GROUP_UNCOMPRESSED_BYTES: i64 = 64 * 1024 * 1024;
const MAX_PARQUET_FOOTER_METADATA_BYTES: u64 = 16 * 1024 * 1024;
const MAX_PARQUET_ROW_GROUPS: usize = 2_048;
const WRITER_TARGET_ROW_GROUP_ROWS: usize = 65_536;
const MAX_DECODED_BATCH_BYTES: usize = 64 * 1024 * 1024;
const MAX_CONTAINER_ITEMS: usize = 1_024;
const MAX_MANIFEST_NODES: usize = 100_000;
const SQLITE_PAGE_SIZE: usize = 4096;
const SQLITE_MIN_PAGE_COUNT: usize = 131_072;
// Scratch disk is separate from the bounded Arrow batches / SQLite page cache.
// Admit longer evidence streams without granting unlimited disk allocation.
const SQLITE_MAX_PAGE_COUNT: usize = 2_097_152;
const SQLITE_EVIDENCE_BYTES_PER_ROW: usize = 1024;
const SCRATCH_PREFIX: &str = "lo2cin4bt-mdbv3-";
const SCRATCH_GLOBAL_LOCK_NAME: &str = ".lo2cin4bt-mdbv3-scratch-recovery.lock";
const SCRATCH_MARKER_SCHEMA: &str = "lo2cin4bt.mdbv3_scratch_owner.v1";
const SCRATCH_CLEANUP_AUTHORITY: &str = "lo2cin4bt_market_data_kernel_v1";
const MAX_SCRATCH_SCAN_ENTRIES: usize = 4096;
const SEAL_STAGING_PREFIX: &str = ".lo2cin4bt-mdbv3-seal-";
const SEAL_CONTROL_PREFIX: &str = ".lo2cin4bt-mdbv3-control-";
const SEAL_GLOBAL_LOCK_NAME: &str = ".lo2cin4bt-mdbv3-recovery.lock";
const SEAL_INITIAL_MARKER_NAME: &str = "initial.json";
const SEAL_READY_MARKER_NAME: &str = "ready.json";
const SEAL_INITIAL_MARKER_TEMP_NAME: &str = ".initial.json.tmp";
const SEAL_READY_MARKER_TEMP_NAME: &str = ".ready.json.tmp";
const STAGING_INITIAL_MARKER_NAME: &str = ".seal-owner-initial.json";
const STAGING_READY_MARKER_NAME: &str = ".seal-owner-ready.json";
const STAGING_INITIAL_MARKER_TEMP_NAME: &str = ".seal-owner-initial.json.tmp";
const STAGING_READY_MARKER_TEMP_NAME: &str = ".seal-owner-ready.json.tmp";
const SEAL_STAGING_MARKER_SCHEMA: &str = "lo2cin4bt.mdbv3_seal_staging_owner.v1";
static SCRATCH_TOKEN_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedExecutionTime {
    pub session_label: String,
    pub event_ns: i64,
    pub available_ns: i64,
    pub bar_open_ns: i64,
    pub bar_close_ns: i64,
}

pub(crate) struct ExecutionTimeResolver {
    sessions: BTreeMap<String, (i64, i64)>,
    row_key_kind: String,
    timestamp_convention: String,
    unit: String,
    step: u64,
    duration_ns: i64,
}

impl ExecutionTimeResolver {
    pub(crate) fn new(
        execution_stream: &Value,
        session_model: &Value,
        authority: &SessionWindowAuthorityInput,
    ) -> Result<Self, String> {
        let session_calendar = required_json_text(session_model, "calendar_id")?;
        let session_timezone = required_json_text(session_model, "timezone")?;
        let session_scope = required_json_text(session_model, "session_scope")?;
        if session_calendar != authority.calendar_id
            || authority.rules_version.trim().is_empty()
            || !matches!(
                (session_calendar, session_timezone, session_scope),
                ("XNYS", "America/New_York", "regular")
                    | ("XKRX", "Asia/Seoul", "regular")
                    | ("XHKG", "Asia/Hong_Kong", "regular")
                    | ("XBSP", "America/Sao_Paulo", "regular")
                    | ("CRYPTO_24_7", "UTC", "24x7")
            )
        {
            return Err("market_data_ingress_timeline_session_authority_invalid".to_string());
        }
        let row_key_kind = required_json_text(execution_stream, "row_key_kind")?.to_string();
        let timestamp_semantics = execution_stream
            .get("timestamp_semantics")
            .and_then(Value::as_object)
            .ok_or_else(|| {
                "market_data_ingress_timeline_timestamp_semantics_invalid".to_string()
            })?;
        let timestamp_convention = timestamp_semantics
            .get("timestamp_convention")
            .and_then(Value::as_str)
            .ok_or_else(|| "market_data_ingress_timeline_timestamp_semantics_invalid".to_string())?
            .to_string();
        let interval_boundary = timestamp_semantics
            .get("interval_boundary")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                "market_data_ingress_timeline_timestamp_semantics_invalid".to_string()
            })?;
        if timestamp_semantics
            .get("availability_policy")
            .and_then(Value::as_str)
            != Some("bar_close")
            || !matches!(
                (timestamp_convention.as_str(), interval_boundary),
                ("bar_open", "left_closed_right_open") | ("bar_close", "left_open_right_closed")
            )
        {
            return Err("market_data_ingress_timeline_timestamp_semantics_invalid".to_string());
        }
        let bar_spec = execution_stream
            .get("bar_spec")
            .and_then(Value::as_object)
            .ok_or_else(|| "market_data_ingress_timeline_bar_spec_invalid".to_string())?;
        if bar_spec.get("aggregation").and_then(Value::as_str) != Some("time")
            || bar_spec.get("price_type").and_then(Value::as_str) != Some("last")
            || bar_spec
                .get("partial_final_bar_policy")
                .and_then(Value::as_str)
                != Some("omit")
        {
            return Err("market_data_ingress_timeline_bar_spec_invalid".to_string());
        }
        let step = bar_spec
            .get("step")
            .and_then(Value::as_u64)
            .filter(|value| *value > 0)
            .ok_or_else(|| "market_data_ingress_timeline_bar_spec_invalid".to_string())?;
        let unit = bar_spec
            .get("unit")
            .and_then(Value::as_str)
            .ok_or_else(|| "market_data_ingress_timeline_bar_spec_invalid".to_string())?
            .to_string();
        let duration_ns = match unit.as_str() {
            "minute" => step.checked_mul(60_000_000_000),
            "hour" => step.checked_mul(3_600_000_000_000),
            "day" if step == 1 => Some(0),
            _ => None,
        }
        .and_then(|value| i64::try_from(value).ok())
        .ok_or_else(|| "market_data_ingress_timeline_bar_spec_invalid".to_string())?;
        Ok(Self {
            sessions: read_verified_session_window_authority(authority)?,
            row_key_kind,
            timestamp_convention,
            unit,
            step,
            duration_ns,
        })
    }

    pub(crate) fn resolve(
        &self,
        raw_label: &str,
        raw_event: i64,
    ) -> Result<ResolvedExecutionTime, String> {
        match self.row_key_kind.as_str() {
            "session_label" if self.unit == "day" && self.step == 1 => {
                let (open_ns, close_ns) = self.sessions.get(raw_label).ok_or_else(|| {
                    format!("market_data_ingress_timeline_session_missing: {raw_label}")
                })?;
                let event_ns = if self.timestamp_convention == "bar_open" {
                    *open_ns
                } else {
                    *close_ns
                };
                Ok(ResolvedExecutionTime {
                    session_label: raw_label.to_string(),
                    event_ns,
                    available_ns: *close_ns,
                    bar_open_ns: *open_ns,
                    bar_close_ns: *close_ns,
                })
            }
            "event_timestamp" if matches!(self.unit.as_str(), "minute" | "hour") => {
                let (open_ns, close_ns) = if self.timestamp_convention == "bar_open" {
                    (
                        raw_event,
                        raw_event.checked_add(self.duration_ns).ok_or_else(|| {
                            "market_data_ingress_timeline_timestamp_overflow".to_string()
                        })?,
                    )
                } else {
                    (
                        raw_event.checked_sub(self.duration_ns).ok_or_else(|| {
                            "market_data_ingress_timeline_timestamp_overflow".to_string()
                        })?,
                        raw_event,
                    )
                };
                let (session_label, _) = self
                    .sessions
                    .iter()
                    .find(|(_, (session_open, session_close))| {
                        open_ns >= *session_open && close_ns <= *session_close
                    })
                    .ok_or_else(|| {
                        "market_data_ingress_timeline_bar_outside_session".to_string()
                    })?;
                Ok(ResolvedExecutionTime {
                    session_label: session_label.clone(),
                    event_ns: raw_event,
                    available_ns: close_ns,
                    bar_open_ns: open_ns,
                    bar_close_ns: close_ns,
                })
            }
            _ => Err("market_data_ingress_timeline_row_key_invalid".to_string()),
        }
    }
}

#[derive(Clone, Debug)]
struct DerivedEligibilityRow {
    feature_id: String,
    source_row_id: String,
    source_session_label: String,
    destination_session_label: Option<String>,
    order_cutoff_ns: Option<i64>,
    destination_open_ns: Option<i64>,
    selected_event_ns: i64,
    selected_available_ns: i64,
    eligible: bool,
    reason: String,
}

#[derive(Default)]
struct ReplayState {
    rows: usize,
    batches: usize,
    row_groups: usize,
    peak_batch_rows: usize,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ScratchOwnerMarker {
    schema_version: String,
    cleanup_authority: String,
    owner_token: String,
    bundle_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct SealTransactionMarker {
    schema_version: String,
    cleanup_authority: String,
    owner_token: String,
    staging_name: String,
    final_name: Option<String>,
    phase: String,
}

struct SealStagingGuard {
    path: PathBuf,
    committed: bool,
}

impl Drop for SealStagingGuard {
    fn drop(&mut self) {
        if !self.committed {
            std::fs::remove_dir_all(&self.path).ok();
        }
    }
}

struct SealSidecar {
    output_root: PathBuf,
    path: PathBuf,
    lock_path: PathBuf,
    lock: Option<File>,
    recovery_required: bool,
    cleaned_up: bool,
}

impl SealSidecar {
    fn remove_markers(&self) -> Result<(), String> {
        for marker_name in [
            SEAL_READY_MARKER_NAME,
            SEAL_READY_MARKER_TEMP_NAME,
            SEAL_INITIAL_MARKER_NAME,
            SEAL_INITIAL_MARKER_TEMP_NAME,
        ] {
            let path = self.path.join(marker_name);
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(format!("seal sidecar cleanup: {error}")),
            }
        }
        Ok(())
    }

    fn cleanup(mut self) -> Result<(), String> {
        // Remove transaction markers while still holding owner.lock so no
        // concurrent recovery worker can observe a partial marker set (e.g.,
        // ready.json without staging).
        self.remove_markers()?;
        let global_lock = lock_seal_global(&self.output_root)?;
        let cleanup_result = (|| -> Result<(), String> {
            if let Some(lock) = self.lock.take() {
                FileExt::unlock(&lock).map_err(|error| format!("seal sidecar unlock: {error}"))?;
                drop(lock);
            }
            match std::fs::remove_file(&self.lock_path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(format!("seal sidecar cleanup: {error}")),
            }
            match std::fs::remove_dir(&self.path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(format!("seal sidecar cleanup: {error}")),
            }
            Ok(())
        })();
        let unlock_result = unlock_seal_global(global_lock);
        self.recovery_required = false;
        self.cleaned_up = true;
        match (cleanup_result, unlock_result) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(error), _) => Err(error),
            (Ok(()), Err(error)) => Err(error),
        }
    }
}

impl Drop for SealSidecar {
    fn drop(&mut self) {
        if self.cleaned_up {
            return;
        }
        if self.recovery_required {
            if let Some(lock) = self.lock.take() {
                FileExt::unlock(&lock).ok();
                drop(lock);
            }
            return;
        }
        // Remove marker files BEFORE unlocking owner.lock so concurrent
        // recovery never sees ready/initial markers after staging was dropped.
        let _ = self.remove_markers();
        let global_lock = lock_seal_global(&self.output_root).ok();
        if let Some(lock) = self.lock.take() {
            FileExt::unlock(&lock).ok();
            drop(lock);
        }
        std::fs::remove_file(&self.lock_path).ok();
        std::fs::remove_dir(&self.path).ok();
        if let Some(global_lock) = global_lock {
            let _ = unlock_seal_global(global_lock);
        }
        self.cleaned_up = true;
    }
}

pub(crate) trait MarketDataBundleV3ReplayBatchConsumer {
    /// A bounded read boundary. Cancellation never fabricates completed rows.
    fn checkpoint(&mut self) -> Result<(), String> { Ok(()) }
    /// Reports a real validation boundary, never fabricated row completion.
    fn phase_progress(&mut self, _phase: &str, _state: &str) -> Result<(), String> {
        self.checkpoint()
    }
    fn consume_validated_batch(
        &mut self,
        spec: &TableSpec,
        batch: &RecordBatch,
    ) -> Result<(), String>;
}

struct NoopReplayBatchConsumer;

impl MarketDataBundleV3ReplayBatchConsumer for NoopReplayBatchConsumer {
    fn consume_validated_batch(
        &mut self,
        _spec: &TableSpec,
        _batch: &RecordBatch,
    ) -> Result<(), String> {
        Ok(())
    }
}

const ENGINE_MANIFEST_MAX_BYTES: usize = 8 * 1024 * 1024;

impl MarketDataBundleV3 {
    /// Files owned by this seal, relative to the bundle directory.
    /// Stock provider receipts have a separate, run-scoped owner.
    pub(crate) fn sealed_inputs(&self) -> BTreeSet<&str> {
        let mut files = BTreeSet::new();
        for spec in flattened_tables(self) {
            files.insert(spec.path.as_str());
            if let Some(derivation) = &spec.source_derivation_input {
                files.insert(derivation.path.as_str());
            }
        }
        if let Some(account) = &self.execution_stream.account_inputs {
            files.insert(account.path.as_str());
        }
        files
    }
}

#[cfg(test)]
mod tests;
