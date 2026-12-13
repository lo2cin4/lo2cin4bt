//! Bounded, non-financial cash runtime control-audit artifact.

use crate::artifact_tables::SharedResultTableWriter;
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

pub const CASH_RUNTIME_AUDIT_SCHEMA: &str = "cash_runtime_audit.v1";
pub const CASH_RUNTIME_AUDIT_TABLE: &str = "cash_runtime_audit";
pub const AUDIT_ROW_GROUP_MAX_ROWS: u32 = 8_192;
pub const AUDIT_ROW_GROUP_MAX_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum AuditRetention {
    Summary,
    Full,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CashRuntimeAuditProvenance {
    pub settlement_currency: String,
    pub currency_source_identity: String,
    pub price_scale: i64,
    pub price_increment: i64,
    pub quantity_scale: i64,
    pub quantity_increment: i64,
    pub money_scale: i64,
    pub money_increment: i64,
    pub cost_policy_key: String,
    pub reservation_policy_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuditWriterConfig {
    pub run_id: String,
    pub candidate_id: String,
    pub request_hash: String,
    pub source_bundle_hash: String,
    pub route_key: String,
    pub effective_window_key: String,
    pub provenance: CashRuntimeAuditProvenance,
    pub stage_root: PathBuf,
    pub final_root: PathBuf,
    pub retention: AuditRetention,
    pub page_cap: u32,
    pub byte_cap: usize,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CashRuntimeAuditRecord {
    pub record_order: u64,
    pub record_id: String,
    pub record_kind: String,
    pub outcome: String,
    pub status: String,
    pub order_id: Option<String>,
    pub fill_id: Option<String>,
    pub side: Option<String>,
    pub reason_code: Option<String>,
    pub effective_time_decimal: Option<String>,
    pub sequence_decimal: Option<String>,
    pub requested_quantity_atoms: Option<String>,
    pub accepted_quantity_atoms: Option<String>,
    pub filled_quantity_atoms: Option<String>,
    pub canceled_quantity_atoms: Option<String>,
    pub remaining_quantity_atoms: Option<String>,
    pub reserved_buy_cash_atoms: Option<String>,
    pub reserved_sell_quantity_atoms: Option<String>,
    pub mark_price_atoms: Option<String>,
    pub mark_available: Option<bool>,
    pub unavailable_reason: Option<String>,
    pub source_row_id: Option<String>,
    pub source_identity: Option<String>,
}

impl CashRuntimeAuditRecord {
    pub fn new(
        order: u64,
        id: impl Into<String>,
        kind: impl Into<String>,
        outcome: impl Into<String>,
        status: impl Into<String>,
    ) -> Self {
        Self {
            record_order: order,
            record_id: id.into(),
            record_kind: kind.into(),
            outcome: outcome.into(),
            status: status.into(),
            order_id: None,
            fill_id: None,
            side: None,
            reason_code: None,
            effective_time_decimal: None,
            sequence_decimal: None,
            requested_quantity_atoms: None,
            accepted_quantity_atoms: None,
            filled_quantity_atoms: None,
            canceled_quantity_atoms: None,
            remaining_quantity_atoms: None,
            reserved_buy_cash_atoms: None,
            reserved_sell_quantity_atoms: None,
            mark_price_atoms: None,
            mark_available: None,
            unavailable_reason: None,
            source_row_id: None,
            source_identity: None,
        }
    }

    pub fn encoded_bytes(&self) -> usize {
        serde_jcs::to_vec(self)
            .map(|bytes| bytes.len())
            .unwrap_or(usize::MAX)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct AuditArtifactManifest {
    pub schema_version: &'static str,
    pub run_id: String,
    pub candidate_id: String,
    pub retention: AuditRetention,
    pub record_count: u64,
    pub control_audit_digest: String,
    pub detail_available: bool,
    pub artifact_file_sha256: Option<String>,
    pub artifact_path: Option<PathBuf>,
    pub published_root: PathBuf,
    pub request_hash: String,
    pub source_bundle_hash: String,
    pub route_key: String,
    pub effective_window_key: String,
    pub provenance: CashRuntimeAuditProvenance,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AuditWriterError {
    InvalidPageCap {
        requested: u32,
    },
    InvalidByteCap,
    StageCollision,
    FinalCollision,
    Cancelled,
    AlreadyPublished,
    BatchTooLarge {
        rows: u32,
        bytes: usize,
    },
    RowOrder {
        expected: u64,
        actual: u64,
    },
    InvalidOutcome,
    InvalidRecord {
        code: &'static str,
    },
    Io {
        stage: &'static str,
        message: String,
    },
    Canonicalization {
        stage: &'static str,
        message: String,
    },
    Poisoned {
        stage: &'static str,
    },
}

impl std::fmt::Display for AuditWriterError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{self:?}")
    }
}
impl std::error::Error for AuditWriterError {}

#[derive(Clone)]
struct ControlAuditDigest {
    hasher: Sha256,
}

impl ControlAuditDigest {
    fn new(config: &AuditWriterConfig) -> Result<Self, AuditWriterError> {
        let context = json!({
            "schema_version": CASH_RUNTIME_AUDIT_SCHEMA,
            "run_id": config.run_id,
            "candidate_id": config.candidate_id,
            "request_hash": config.request_hash,
            "source_bundle_hash": config.source_bundle_hash,
            "route_key": config.route_key,
            "effective_window_key": config.effective_window_key,
            "provenance": &config.provenance,
        });
        let bytes =
            serde_jcs::to_vec(&context).map_err(|error| AuditWriterError::Canonicalization {
                stage: "context_jcs",
                message: error.to_string(),
            })?;
        let mut hasher = Sha256::new();
        append_domain_bytes(&mut hasher, &bytes);
        Ok(Self { hasher })
    }

    fn append(&mut self, record: &CashRuntimeAuditRecord) -> Result<(), AuditWriterError> {
        let bytes =
            serde_jcs::to_vec(record).map_err(|error| AuditWriterError::Canonicalization {
                stage: "record_jcs",
                message: error.to_string(),
            })?;
        append_domain_bytes(&mut self.hasher, &bytes);
        Ok(())
    }

    fn finish(&self) -> String {
        self.hasher
            .clone()
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }
}

fn append_domain_bytes(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update(CASH_RUNTIME_AUDIT_SCHEMA.as_bytes());
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

pub struct CashRuntimeAuditWriter {
    config: AuditWriterConfig,
    stage_rows_path: PathBuf,
    table_writer: Option<SharedResultTableWriter>,
    pending_rows: Vec<(BTreeMap<String, Value>, usize)>,
    pending_bytes: usize,
    rows_written: u64,
    bytes_written: u64,
    next_record_order: Option<u64>,
    digest: ControlAuditDigest,
    cancelled: bool,
    poisoned: Option<AuditWriterError>,
}

impl CashRuntimeAuditWriter {
    pub fn open(config: AuditWriterConfig) -> Result<Self, AuditWriterError> {
        if config.page_cap == 0 || config.page_cap > AUDIT_ROW_GROUP_MAX_ROWS {
            return Err(AuditWriterError::InvalidPageCap {
                requested: config.page_cap,
            });
        }
        if config.byte_cap == 0 || config.byte_cap > AUDIT_ROW_GROUP_MAX_BYTES {
            return Err(AuditWriterError::InvalidByteCap);
        }
        if config.stage_root.exists() {
            return Err(AuditWriterError::StageCollision);
        }
        if config.final_root.exists() {
            return Err(AuditWriterError::FinalCollision);
        }
        let digest = ControlAuditDigest::new(&config)?;
        fs::create_dir_all(&config.stage_root)
            .map_err(|error| Self::io_error("stage_create", error))?;
        let stage_rows_path = config.stage_root.join("cash_runtime_audit.v1.parquet");
        let table_writer = match config.retention {
            AuditRetention::Summary => None,
            AuditRetention::Full => Some(
                SharedResultTableWriter::create(&stage_rows_path, CASH_RUNTIME_AUDIT_TABLE, &[])
                    .map_err(|message| AuditWriterError::Io {
                        stage: "parquet_create",
                        message,
                    })?,
            ),
        };
        Ok(Self {
            config,
            stage_rows_path,
            table_writer,
            pending_rows: Vec::new(),
            pending_bytes: 0,
            rows_written: 0,
            bytes_written: 0,
            next_record_order: None,
            digest,
            cancelled: false,
            poisoned: None,
        })
    }

    pub fn append_batch(
        &mut self,
        records: &[CashRuntimeAuditRecord],
    ) -> Result<(), AuditWriterError> {
        self.ensure_writable()?;
        if records.is_empty() {
            return Ok(());
        }
        if records.len() > self.config.page_cap as usize {
            return Err(AuditWriterError::BatchTooLarge {
                rows: records.len() as u32,
                bytes: records
                    .iter()
                    .map(CashRuntimeAuditRecord::encoded_bytes)
                    .sum(),
            });
        }

        let mut canonical = Vec::with_capacity(records.len());
        let mut batch_bytes = 0usize;
        let mut expected = self.next_record_order.unwrap_or(records[0].record_order);
        for record in records {
            validate_record(record)?;
            if record.record_order != expected {
                return Err(AuditWriterError::RowOrder {
                    expected,
                    actual: record.record_order,
                });
            }
            expected = expected.checked_add(1).ok_or(AuditWriterError::RowOrder {
                expected,
                actual: record.record_order,
            })?;
            let bytes =
                serde_jcs::to_vec(record).map_err(|error| AuditWriterError::Canonicalization {
                    stage: "record_jcs",
                    message: error.to_string(),
                })?;
            batch_bytes =
                batch_bytes
                    .checked_add(bytes.len())
                    .ok_or(AuditWriterError::Poisoned {
                        stage: "batch_bytes",
                    })?;
            canonical.push(bytes);
        }
        if batch_bytes > self.config.byte_cap {
            return Err(AuditWriterError::BatchTooLarge {
                rows: records.len() as u32,
                bytes: batch_bytes,
            });
        }

        if self.config.retention == AuditRetention::Full {
            let pending_cap = self.config.byte_cap.min(AUDIT_ROW_GROUP_MAX_BYTES);
            for (record, bytes) in records.iter().zip(canonical.iter()) {
                if bytes.len() > pending_cap {
                    return Err(AuditWriterError::BatchTooLarge {
                        rows: 1,
                        bytes: bytes.len(),
                    });
                }
                let would_exceed = self.pending_bytes.checked_add(bytes.len()).ok_or(
                    AuditWriterError::Poisoned {
                        stage: "pending_bytes",
                    },
                )? > pending_cap;
                if would_exceed && !self.pending_rows.is_empty() {
                    self.flush_pending_rows()?;
                }
                self.pending_rows.push((record_values(record), bytes.len()));
                self.pending_bytes = self.pending_bytes.checked_add(bytes.len()).ok_or(
                    AuditWriterError::Poisoned {
                        stage: "pending_bytes",
                    },
                )?;
                if self.pending_rows.len() >= self.config.page_cap as usize {
                    self.flush_pending_rows()?;
                }
            }
        }

        for record in records {
            self.digest.append(record)?;
        }
        self.rows_written = self
            .rows_written
            .checked_add(records.len() as u64)
            .ok_or(AuditWriterError::Poisoned { stage: "row_count" })?;
        self.bytes_written = self
            .bytes_written
            .checked_add(batch_bytes as u64)
            .ok_or(AuditWriterError::Poisoned { stage: "row_bytes" })?;
        self.next_record_order = Some(expected);
        Ok(())
    }

    pub fn cancel(&mut self) {
        self.cancelled = true;
        self.write_diagnostic("cancelled");
    }

    pub fn finish(mut self) -> Result<AuditArtifactManifest, AuditWriterError> {
        if let Some(failure) = self.poisoned.clone() {
            return Err(failure);
        }
        if self.cancelled {
            return Err(AuditWriterError::Cancelled);
        }
        self.flush_pending_rows()?;
        if let Some(writer) = self.table_writer.take() {
            writer.finish().map_err(|message| AuditWriterError::Io {
                stage: "parquet_finish",
                message,
            })?;
        }

        let digest = self.digest.finish();
        let (artifact_file_sha256, detail_available, artifact_path) = match self.config.retention {
            AuditRetention::Summary => (None, false, None),
            AuditRetention::Full => {
                let hash = sha256_file(&self.stage_rows_path)
                    .map_err(|error| Self::io_error("parquet_hash", error))?;
                (Some(hash), true, Some(self.stage_rows_path.clone()))
            }
        };
        let manifest_path = self
            .config
            .stage_root
            .join("cash_runtime_audit.v1.manifest.json");
        let manifest_json = json!({
            "schema_version": CASH_RUNTIME_AUDIT_SCHEMA,
            "run_id": self.config.run_id,
            "candidate_id": self.config.candidate_id,
            "retention": retention_label(self.config.retention),
            "record_count": self.rows_written,
            "control_audit_digest": digest,
            "detail_available": detail_available,
            "artifact_file_sha256": artifact_file_sha256,
            "artifact_path": artifact_path.as_ref().and_then(|p|p.file_name()).and_then(|s|s.to_str()),
            "request_hash": self.config.request_hash,
            "source_bundle_hash": self.config.source_bundle_hash,
            "route_key": self.config.route_key,
            "effective_window_key": self.config.effective_window_key,
            "provenance": &self.config.provenance,
            "row_bytes": self.bytes_written,
        });
        let manifest_bytes = serde_json::to_vec_pretty(&manifest_json).map_err(|error| {
            AuditWriterError::Canonicalization {
                stage: "manifest_json",
                message: error.to_string(),
            }
        })?;
        fs::write(&manifest_path, manifest_bytes)
            .map_err(|error| Self::io_error("manifest_write", error))?;
        if self.config.final_root.exists() {
            self.write_diagnostic("final_collision");
            return Err(AuditWriterError::FinalCollision);
        }
        if let Some(parent) = self.config.final_root.parent() {
            fs::create_dir_all(parent).map_err(|error| Self::io_error("final_parent", error))?;
        }
        fs::rename(&self.config.stage_root, &self.config.final_root)
            .map_err(|error| Self::io_error("publish_rename", error))?;
        let published_artifact =
            artifact_path.map(|_| self.config.final_root.join("cash_runtime_audit.v1.parquet"));
        Ok(AuditArtifactManifest {
            schema_version: CASH_RUNTIME_AUDIT_SCHEMA,
            run_id: self.config.run_id,
            candidate_id: self.config.candidate_id,
            retention: self.config.retention,
            record_count: self.rows_written,
            control_audit_digest: digest,
            detail_available,
            artifact_file_sha256,
            artifact_path: published_artifact,
            published_root: self.config.final_root,
            request_hash: self.config.request_hash,
            source_bundle_hash: self.config.source_bundle_hash,
            route_key: self.config.route_key,
            effective_window_key: self.config.effective_window_key,
            provenance: self.config.provenance,
        })
    }

    pub fn rows_written(&self) -> u64 {
        self.rows_written
    }
    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }
    pub fn in_memory_row_count(&self) -> usize {
        self.pending_rows.len()
    }
    pub fn in_memory_byte_count(&self) -> usize {
        self.pending_bytes
    }
    pub fn control_audit_digest(&self) -> String {
        self.digest.finish()
    }
    pub fn stage_root(&self) -> &Path {
        &self.config.stage_root
    }
    pub fn final_root(&self) -> &Path {
        &self.config.final_root
    }

    fn ensure_writable(&self) -> Result<(), AuditWriterError> {
        if let Some(failure) = &self.poisoned {
            return Err(failure.clone());
        }
        if self.cancelled {
            return Err(AuditWriterError::Cancelled);
        }
        if self.table_writer.is_none() && self.config.retention == AuditRetention::Full {
            return Err(AuditWriterError::AlreadyPublished);
        }
        Ok(())
    }

    fn flush_pending_rows(&mut self) -> Result<(), AuditWriterError> {
        if self.pending_rows.is_empty() {
            return Ok(());
        }
        let pending = std::mem::take(&mut self.pending_rows);
        let chunk_bytes = pending
            .iter()
            .map(|(_, bytes)| *bytes)
            .try_fold(0usize, |total, bytes| total.checked_add(bytes))
            .ok_or(AuditWriterError::Poisoned {
                stage: "pending_bytes",
            })?;
        let chunk = pending.into_iter().map(|(row, _)| row).collect::<Vec<_>>();
        self.pending_bytes =
            self.pending_bytes
                .checked_sub(chunk_bytes)
                .ok_or(AuditWriterError::Poisoned {
                    stage: "pending_bytes",
                })?;
        let writer = self
            .table_writer
            .as_mut()
            .ok_or(AuditWriterError::AlreadyPublished)?;
        if let Err(message) = writer.append(&chunk) {
            let failure = AuditWriterError::Io {
                stage: "parquet_append",
                message,
            };
            self.poisoned = Some(failure.clone());
            self.write_diagnostic("parquet_append");
            return Err(failure);
        }
        Ok(())
    }

    fn write_diagnostic(&self, code: &str) {
        let _ = fs::write(
            self.config.stage_root.join("diagnostic.txt"),
            format!("stage=cash_runtime_audit\ncode={code}\n"),
        );
    }

    fn io_error(stage: &'static str, error: std::io::Error) -> AuditWriterError {
        AuditWriterError::Io {
            stage,
            message: error.to_string(),
        }
    }
}

fn validate_record(record: &CashRuntimeAuditRecord) -> Result<(), AuditWriterError> {
    if record.record_id.is_empty() || record.record_kind.is_empty() || record.status.is_empty() {
        return Err(AuditWriterError::InvalidRecord { code: "identity" });
    }
    match record.record_kind.as_str() {
        "order_state" | "reservation_snapshot" => {
            if record.outcome == "not_submitted" {
                return Err(AuditWriterError::InvalidOutcome);
            }
        }
        "rejection" if record.outcome == "rejected" => {}
        "not_submitted" if record.outcome == "not_submitted" => {}
        "cancel"
            if matches!(
                record.outcome.as_str(),
                "cancel_requested" | "cancel_acknowledged"
            ) => {}
        "mark_status" if matches!(record.outcome.as_str(), "available" | "unavailable") => {}
        "rejection" | "not_submitted" | "cancel" | "mark_status" => {
            return Err(AuditWriterError::InvalidOutcome);
        }
        _ => {
            return Err(AuditWriterError::InvalidRecord {
                code: "record_kind",
            })
        }
    }
    for value in [
        record.effective_time_decimal.as_deref(),
        record.sequence_decimal.as_deref(),
        record.requested_quantity_atoms.as_deref(),
        record.accepted_quantity_atoms.as_deref(),
        record.filled_quantity_atoms.as_deref(),
        record.canceled_quantity_atoms.as_deref(),
        record.remaining_quantity_atoms.as_deref(),
        record.reserved_buy_cash_atoms.as_deref(),
        record.reserved_sell_quantity_atoms.as_deref(),
        record.mark_price_atoms.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        if !is_canonical_decimal(value) {
            return Err(AuditWriterError::InvalidRecord { code: "decimal" });
        }
    }
    if record.record_kind == "mark_status" {
        match (record.outcome.as_str(), record.mark_available) {
            ("available", Some(true)) if record.mark_price_atoms.is_some() => {}
            ("available", Some(true)) => {
                return Err(AuditWriterError::InvalidRecord {
                    code: "mark_price_required",
                });
            }
            ("unavailable", Some(false))
                if record.unavailable_reason.is_some() && record.mark_price_atoms.is_none() => {}
            ("unavailable", Some(false)) => {
                return Err(AuditWriterError::InvalidRecord {
                    code: "mark_unavailable",
                });
            }
            _ => {
                return Err(AuditWriterError::InvalidRecord {
                    code: "mark_availability_required",
                })
            }
        }
    } else if record.mark_available.is_some()
        || record.mark_price_atoms.is_some()
        || record.unavailable_reason.is_some()
    {
        return Err(AuditWriterError::InvalidRecord {
            code: "mark_fields_require_mark_status",
        });
    }
    Ok(())
}

fn is_canonical_decimal(value: &str) -> bool {
    if value.is_empty() {
        return false;
    }
    let digits = value.strip_prefix('-').unwrap_or(value);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return false;
    }
    digits == "0" || !digits.starts_with('0')
}

fn record_values(record: &CashRuntimeAuditRecord) -> BTreeMap<String, Value> {
    let mut values = BTreeMap::new();
    values.insert("record_order".into(), Value::from(record.record_order));
    values.insert("record_id".into(), Value::String(record.record_id.clone()));
    values.insert(
        "record_kind".into(),
        Value::String(record.record_kind.clone()),
    );
    values.insert("outcome".into(), Value::String(record.outcome.clone()));
    values.insert("status".into(), Value::String(record.status.clone()));
    insert_optional(&mut values, "order_id", &record.order_id);
    insert_optional(&mut values, "fill_id", &record.fill_id);
    insert_optional(&mut values, "side", &record.side);
    insert_optional(&mut values, "reason_code", &record.reason_code);
    insert_optional(
        &mut values,
        "effective_time_decimal",
        &record.effective_time_decimal,
    );
    insert_optional(&mut values, "sequence_decimal", &record.sequence_decimal);
    insert_optional(
        &mut values,
        "requested_quantity_atoms",
        &record.requested_quantity_atoms,
    );
    insert_optional(
        &mut values,
        "accepted_quantity_atoms",
        &record.accepted_quantity_atoms,
    );
    insert_optional(
        &mut values,
        "filled_quantity_atoms",
        &record.filled_quantity_atoms,
    );
    insert_optional(
        &mut values,
        "canceled_quantity_atoms",
        &record.canceled_quantity_atoms,
    );
    insert_optional(
        &mut values,
        "remaining_quantity_atoms",
        &record.remaining_quantity_atoms,
    );
    insert_optional(
        &mut values,
        "reserved_buy_cash_atoms",
        &record.reserved_buy_cash_atoms,
    );
    insert_optional(
        &mut values,
        "reserved_sell_quantity_atoms",
        &record.reserved_sell_quantity_atoms,
    );
    insert_optional(&mut values, "mark_price_atoms", &record.mark_price_atoms);
    values.insert(
        "mark_available".into(),
        record
            .mark_available
            .map(Value::from)
            .unwrap_or(Value::Null),
    );
    insert_optional(
        &mut values,
        "unavailable_reason",
        &record.unavailable_reason,
    );
    insert_optional(&mut values, "source_row_id", &record.source_row_id);
    insert_optional(&mut values, "source_identity", &record.source_identity);
    values
}

fn insert_optional(values: &mut BTreeMap<String, Value>, key: &str, value: &Option<String>) {
    values.insert(
        key.to_string(),
        value.clone().map(Value::String).unwrap_or(Value::Null),
    );
}

fn retention_label(retention: AuditRetention) -> &'static str {
    match retention {
        AuditRetention::Summary => "summary",
        AuditRetention::Full => "full",
    }
}

fn sha256_file(path: &Path) -> std::io::Result<String> {
    let bytes = fs::read(path)?;
    let digest = Sha256::digest(bytes);
    Ok(digest.iter().map(|byte| format!("{byte:02x}")).collect())
}
