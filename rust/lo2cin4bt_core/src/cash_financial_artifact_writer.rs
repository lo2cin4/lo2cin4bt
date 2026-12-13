//! Bounded F6 cash financial artifact writer over the shared Parquet boundary.

use crate::artifact_tables::SharedResultTableWriter;
use crate::cash_event_sink::{
    verify_canonical_event_payload, CanonicalContext, CanonicalEventDigest, SinkError,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

pub const CASH_FINANCIAL_EVENTS_SCHEMA: &str = "cash_financial_events.v1";
pub const ROW_GROUP_MAX_ROWS: u32 = 8_192;
pub const ROW_GROUP_MAX_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ColumnSpec {
    pub name: &'static str,
    pub logical_type: &'static str,
    pub required: bool,
}

pub const CASH_FINANCIAL_EVENT_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec {
        name: "stable_event_id",
        logical_type: "utf8",
        required: true,
    },
    ColumnSpec {
        name: "event_order",
        logical_type: "uint64",
        required: true,
    },
    ColumnSpec {
        name: "fill_id",
        logical_type: "utf8",
        required: false,
    },
    ColumnSpec {
        name: "event_kind",
        logical_type: "utf8",
        required: true,
    },
    ColumnSpec {
        name: "effective_time_decimal",
        logical_type: "utf8_decimal",
        required: true,
    },
    ColumnSpec {
        name: "sequence_decimal",
        logical_type: "utf8_decimal",
        required: true,
    },
    ColumnSpec {
        name: "canonical_payload",
        logical_type: "utf8",
        required: true,
    },
];

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CashFinancialEventRow {
    pub stable_event_id: String,
    pub event_order: u64,
    pub fill_id: Option<String>,
    pub event_kind: String,
    pub effective_time_decimal: String,
    pub sequence_decimal: String,
    /// JCS canonical bytes represented as UTF-8 without parsing, normalizing,
    /// or re-serializing the JSON value.
    pub canonical_payload: String,
}

impl CashFinancialEventRow {
    pub fn encoded_bytes(&self) -> usize {
        let fill_bytes = self.fill_id.as_ref().map_or(0, String::len);
        self.stable_event_id.len()
            + fill_bytes
            + self.event_kind.len()
            + self.effective_time_decimal.len()
            + self.sequence_decimal.len()
            + self.canonical_payload.len()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SinkFullEventRow {
    pub cursor: u64,
    pub event_id: String,
    pub sequence_decimal: String,
    pub canonical_payload: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SinkAdapterError {
    CursorOrder {
        previous: u64,
        actual: u64,
    },
    InvalidUtf8 {
        event_id: String,
    },
    InvalidPayload {
        event_id: String,
    },
    MissingIndex {
        event_id: String,
        field: &'static str,
    },
    EventIdMismatch {
        row: String,
        payload: String,
    },
    SequenceMismatch {
        event_id: String,
        row: String,
        payload: String,
    },
    Canonical {
        event_id: String,
        code: String,
    },
    Writer(WriterError),
}

pub fn append_sink_full_page(
    writer: &mut CashFinancialArtifactWriter,
    page: &[SinkFullEventRow],
    after_cursor: u64,
    context: &CanonicalContext,
) -> Result<u64, SinkAdapterError> {
    let result = (|| {
        if page.is_empty() {
            return Ok(after_cursor);
        }
        if writer.source_digest.is_none() {
            writer.source_digest = Some(
                CanonicalEventDigest::new(context)
                    .map_err(|error| adapter_canonical_error("<context>", error))?,
            );
        }
        let mut previous_cursor = after_cursor;
        let ordinal_base = writer.rows_written();
        let mut rows = Vec::with_capacity(page.len());
        let mut canonical_bytes = Vec::with_capacity(page.len());
        for (index, source) in page.iter().enumerate() {
            if source.cursor <= previous_cursor {
                return Err(SinkAdapterError::CursorOrder {
                    previous: previous_cursor,
                    actual: source.cursor,
                });
            }
            previous_cursor = source.cursor;
            let verified = verify_canonical_event_payload(&source.canonical_payload, context)
                .map_err(|error| adapter_canonical_error(&source.event_id, error))?;
            let payload_text =
                String::from_utf8(verified.canonical_bytes.clone()).map_err(|_| {
                    SinkAdapterError::InvalidUtf8 {
                        event_id: source.event_id.clone(),
                    }
                })?;
            if verified.event.event_id != source.event_id {
                return Err(SinkAdapterError::EventIdMismatch {
                    row: source.event_id.clone(),
                    payload: verified.event.event_id,
                });
            }
            if verified.event.sequence_decimal != source.sequence_decimal {
                return Err(SinkAdapterError::SequenceMismatch {
                    event_id: source.event_id.clone(),
                    row: source.sequence_decimal.clone(),
                    payload: verified.event.sequence_decimal,
                });
            }
            let event_order = ordinal_base.checked_add(index as u64 + 1).ok_or({
                SinkAdapterError::Writer(WriterError::Poisoned {
                    stage: "event_order",
                })
            })?;
            canonical_bytes.push(verified.canonical_bytes);
            rows.push(CashFinancialEventRow {
                stable_event_id: source.event_id.clone(),
                event_order,
                fill_id: verified.event.fill_id,
                event_kind: verified.event.event_kind,
                effective_time_decimal: verified.event.effective_time_decimal,
                sequence_decimal: source.sequence_decimal.clone(),
                canonical_payload: payload_text,
            });
        }
        writer
            .append_batch(&rows)
            .map_err(SinkAdapterError::Writer)?;
        if let Some(digest) = writer.source_digest.as_mut() {
            for (source, bytes) in page.iter().zip(canonical_bytes.iter()) {
                digest
                    .append_event(bytes, &source.event_id)
                    .map_err(|error| adapter_canonical_error(&source.event_id, error))?;
            }
        }
        Ok(previous_cursor)
    })();
    if result.is_err() && writer.poisoned.is_none() {
        writer.poisoned = Some(WriterError::Poisoned {
            stage: "sink_adapter",
        });
    }
    result
}

fn adapter_canonical_error(event_id: &str, error: SinkError) -> SinkAdapterError {
    SinkAdapterError::Canonical {
        event_id: event_id.to_string(),
        code: error.to_string(),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CashArtifactProvenance {
    pub model_key: String,
    pub input_key: String,
    pub window_key: String,
    pub seed_key: String,
    pub build_key: String,
    pub account_scope: String,
    pub cost_scope: String,
    pub reservation_scope: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WriterConfig {
    pub run_id: String,
    pub candidate_id: String,
    pub stage_root: PathBuf,
    pub final_root: PathBuf,
    pub page_cap: u32,
    pub byte_cap: usize,
    pub provenance: CashArtifactProvenance,
    /// This digest is produced by the committed cash sink; the writer persists
    /// it and never creates a second financial digest algorithm.
    pub expected_financial_digest: String,
    pub expected_financial_count: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CashArtifactManifest {
    pub schema_version: &'static str,
    pub run_id: String,
    pub candidate_id: String,
    pub financial_event_count: u64,
    pub financial_digest: String,
    pub artifact_file_sha256: String,
    pub provenance: CashArtifactProvenance,
    pub detail_available: bool,
    pub row_count: u64,
    pub row_bytes: u64,
    pub published_root: PathBuf,
    pub artifact_path: PathBuf,
}

pub const CASH_FILL_LINEAGE_SCHEMA: &str = "cash_fill_lineage.v1";
pub const CASH_VALUATION_SERIES_SCHEMA: &str = "cash_valuation_series.v1";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CashValuationSeriesRow {
    pub positions: Option<Value>,
    pub stable_mark_event_id: String,
    pub source_row_id: String,
    pub source_identity: String,
    pub event_time_ns: String,
    pub available_time_ns: String,
    pub sequence_decimal: String,
    pub mark_price_atoms: String,
    pub cash_atoms: String,
    pub position_quantity_atoms: String,
    pub position_basis_atoms: String,
    pub entry_fee_pool_atoms: String,
    pub market_value_atoms: String,
    pub receivable_atoms: String,
    pub unrealized_atoms: String,
    pub nav_atoms: String,
    pub currency: String,
    pub currency_source_identity: String,
    pub price_scale: String,
    pub price_basis: String,
    pub corporate_action_status: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CashValuationSeriesArtifact {
    pub schema_version: &'static str,
    pub path: PathBuf,
    pub manifest_path: PathBuf,
    pub artifact_file_sha256: String,
    pub manifest_sha256: String,
    pub row_count: u64,
}

/// Publish exact valuation rows independently of the locked financial-event v1
/// artifact. The manifest binds the series to the sealed run and input.
#[expect(clippy::too_many_arguments, reason = "Keep the independent evidence and economic identity inputs explicit at the artifact boundary")]
pub fn write_cash_valuation_series(
    run_root: &Path,
    run_id: &str,
    candidate_id: &str,
    request_id: &str,
    request_hash: &str,
    source_bundle_id: &str,
    source_content_hash: &str,
    valuation_model_id: &str,
    series_complete: bool,
    expected_mark_count: u64,
    rows: &[CashValuationSeriesRow],
) -> Result<CashValuationSeriesArtifact, WriterError> {
    if run_id.is_empty()
        || candidate_id.is_empty()
        || request_id.is_empty()
        || request_hash.is_empty()
        || source_bundle_id.is_empty()
        || source_content_hash.is_empty()
        || valuation_model_id.is_empty()
        || (series_complete && (rows.is_empty() || rows.len() as u64 != expected_mark_count))
        || rows.len() as u64 > expected_mark_count
        || rows.iter().any(|row| {
            row.stable_mark_event_id.is_empty()
                || row.source_row_id.is_empty()
                || row.source_identity.is_empty()
                || row.event_time_ns.parse::<i64>().is_err()
                || row.available_time_ns.parse::<i64>().is_err()
                || row.sequence_decimal.parse::<u64>().is_err()
                || row.mark_price_atoms.parse::<i64>().is_err()
                || row.cash_atoms.parse::<i64>().is_err()
                || row.position_quantity_atoms.parse::<i64>().is_err()
                || row.position_basis_atoms.parse::<i64>().is_err()
                || row.entry_fee_pool_atoms.parse::<i64>().is_err()
                || row.market_value_atoms.parse::<i64>().is_err()
                || row.receivable_atoms.parse::<i64>().is_err()
                || row.unrealized_atoms.parse::<i64>().is_err()
                || row.nav_atoms.parse::<i64>().is_err()
                || row.currency.is_empty()
                || row.currency_source_identity.is_empty()
                || row.price_scale.parse::<i64>().is_err()
                || row.price_basis.is_empty()
                || row.corporate_action_status.is_empty()
                || !valuation_row_accounting_identity_holds(row)
        })
        || rows
            .iter()
            .map(|row| row.stable_mark_event_id.as_str())
            .collect::<std::collections::HashSet<_>>()
            .len()
            != rows.len()
    {
        return Err(WriterError::Io {
            stage: "valuation_series_validate",
            message: "cash valuation series has invalid identity, completeness, exact atoms, or duplicate mark IDs".into(),
        });
    }

    let final_root = run_root.join("cash_valuation_series.v1");
    if final_root.exists() {
        return Err(WriterError::FinalCollision);
    }
    fs::create_dir_all(run_root)
        .map_err(|error| CashFinancialArtifactWriter::io_error("valuation_stage_create", error))?;
    let stage_dir = tempfile::Builder::new()
        .prefix(".cash_valuation_series.v1.stage-")
        .tempdir_in(run_root)
        .map_err(|error| CashFinancialArtifactWriter::io_error("valuation_stage_create", error))?;
    let stage_path = stage_dir.path().join("cash_valuation_series.v1.parquet");
    let path = final_root.join("cash_valuation_series.v1.parquet");
    let stage_manifest_path = stage_dir
        .path()
        .join("cash_valuation_series.v1.manifest.json");
    let manifest_path = final_root.join("cash_valuation_series.v1.manifest.json");

    let values = rows
        .iter()
        .map(|row| {
            let mut value = BTreeMap::from([
                (
                    "stable_mark_event_id".into(),
                    Value::String(row.stable_mark_event_id.clone()),
                ),
                (
                    "source_row_id".into(),
                    Value::String(row.source_row_id.clone()),
                ),
                (
                    "source_identity".into(),
                    Value::String(row.source_identity.clone()),
                ),
                (
                    "event_time_ns".into(),
                    Value::String(row.event_time_ns.clone()),
                ),
                (
                    "available_time_ns".into(),
                    Value::String(row.available_time_ns.clone()),
                ),
                (
                    "sequence_decimal".into(),
                    Value::String(row.sequence_decimal.clone()),
                ),
                (
                    "mark_price_atoms".into(),
                    Value::String(row.mark_price_atoms.clone()),
                ),
                ("cash_atoms".into(), Value::String(row.cash_atoms.clone())),
                (
                    "position_quantity_atoms".into(),
                    Value::String(row.position_quantity_atoms.clone()),
                ),
                (
                    "position_basis_atoms".into(),
                    Value::String(row.position_basis_atoms.clone()),
                ),
                (
                    "entry_fee_pool_atoms".into(),
                    Value::String(row.entry_fee_pool_atoms.clone()),
                ),
                (
                    "receivable_atoms".into(),
                    Value::String(row.receivable_atoms.clone()),
                ),
                (
                    "market_value_atoms".into(),
                    Value::String(row.market_value_atoms.clone()),
                ),
                (
                    "unrealized_atoms".into(),
                    Value::String(row.unrealized_atoms.clone()),
                ),
                ("nav_atoms".into(), Value::String(row.nav_atoms.clone())),
                ("currency".into(), Value::String(row.currency.clone())),
                (
                    "currency_source_identity".into(),
                    Value::String(row.currency_source_identity.clone()),
                ),
                ("price_scale".into(), Value::String(row.price_scale.clone())),
                ("price_basis".into(), Value::String(row.price_basis.clone())),
                (
                    "corporate_action_status".into(),
                    Value::String(row.corporate_action_status.clone()),
                ),
            ]);
            if let Some(positions) = &row.positions {
                for key in ["mark_price_atoms", "position_quantity_atoms", "position_basis_atoms", "entry_fee_pool_atoms", "price_scale"] { value.insert(key.into(), Value::Null); }
                value.insert("account_scope".into(), json!("shared_candidate_wallet"));
                value.insert("positions_json".into(), Value::String(serde_json::to_string(positions).expect("native JSON value serializes")));
            }
            value
        })
        .collect::<Vec<_>>();
    let mut writer = SharedResultTableWriter::create(&stage_path, "cash_valuation_series", &values)
        .map_err(|message| WriterError::Io {
            stage: "valuation_series_create",
            message,
        })?;
    for chunk in values.chunks(8_192) {
        writer.append(chunk).map_err(|message| WriterError::Io {
            stage: "valuation_series_append",
            message,
        })?;
    }
    writer.finish().map_err(|message| WriterError::Io {
        stage: "valuation_series_finish",
        message,
    })?;
    sync_file(&stage_path)
        .map_err(|error| CashFinancialArtifactWriter::io_error("valuation_series_sync", error))?;
    let artifact_file_sha256 = sha256_file(&stage_path)
        .map_err(|error| CashFinancialArtifactWriter::io_error("valuation_series_hash", error))?;
    let manifest = json!({
        "schema_version": CASH_VALUATION_SERIES_SCHEMA,
        "run_id": run_id,
        "candidate_id": candidate_id,
        "request_id": request_id,
        "request_hash": request_hash,
        "source_bundle_id": source_bundle_id,
        "source_content_hash": source_content_hash,
        "valuation_model_id": valuation_model_id,
        "series_complete": series_complete,
        "expected_mark_count": expected_mark_count,
        "observed_mark_count": rows.len(),
        "row_count": rows.len(),
        "artifact_file_sha256": artifact_file_sha256,
        "artifact_path": path.file_name().and_then(|s|s.to_str()),
    });
    let manifest_bytes = serde_json::to_vec_pretty(&manifest).map_err(|error| WriterError::Io {
        stage: "valuation_manifest_encode",
        message: error.to_string(),
    })?;
    write_synced_new_file(&stage_manifest_path, &manifest_bytes).map_err(|error| {
        CashFinancialArtifactWriter::io_error("valuation_manifest_write", error)
    })?;
    let manifest_sha256 = Sha256::digest(&manifest_bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    if final_root.exists() {
        return Err(WriterError::FinalCollision);
    }
    fs::rename(stage_dir.path(), &final_root)
        .map_err(|error| CashFinancialArtifactWriter::io_error("valuation_publish", error))?;
    let _ = stage_dir.keep();

    Ok(CashValuationSeriesArtifact {
        schema_version: CASH_VALUATION_SERIES_SCHEMA,
        path,
        manifest_path,
        artifact_file_sha256,
        manifest_sha256,
        row_count: rows.len() as u64,
    })
}

fn valuation_row_accounting_identity_holds(row: &CashValuationSeriesRow) -> bool {
    if let Some(positions) = &row.positions {
        let Some(positions) = positions.as_object() else { return false; };
        let parse = |key: &str| -> Option<i64> { match key { "cash_atoms" => row.cash_atoms.parse().ok(), "nav_atoms" => row.nav_atoms.parse().ok(), _ => None } };
        let Some(cash) = parse("cash_atoms") else { return false; };
        let total = positions.values().try_fold(cash, |sum, position| {
            sum.checked_add(position["market_value_atoms"].as_str()?.parse::<i64>().ok()?)?
                .checked_add(position["receivable_atoms"].as_str()?.parse::<i64>().ok()?)
        });
        return !positions.is_empty() && total == parse("nav_atoms");
    }
    let (
        Ok(mark),
        Ok(cash),
        Ok(quantity),
        Ok(basis),
        Ok(entry_fee_pool),
        Ok(market_value),
        Ok(unrealized),
        Ok(nav),
        Ok(receivable),
    ) = (
        row.mark_price_atoms.parse::<i64>(),
        row.cash_atoms.parse::<i64>(),
        row.position_quantity_atoms.parse::<i64>(),
        row.position_basis_atoms.parse::<i64>(),
        row.entry_fee_pool_atoms.parse::<i64>(),
        row.market_value_atoms.parse::<i64>(),
        row.unrealized_atoms.parse::<i64>(),
        row.nav_atoms.parse::<i64>(),
        row.receivable_atoms.parse::<i64>(),
    )
    else {
        return false;
    };
    if mark <= 0 {
        return false;
    }
    if quantity == 0 {
        return basis == 0
            && entry_fee_pool == 0
            && market_value == 0
            && unrealized == 0
            && cash.checked_add(receivable) == Some(nav);
    }
    quantity > 0
        && quantity.checked_mul(mark) == Some(market_value)
        && basis
            .checked_add(entry_fee_pool)
            .and_then(|cost| market_value.checked_sub(cost))
            == Some(unrealized)
        && cash.checked_add(market_value).and_then(|v|v.checked_add(receivable)) == Some(nav)
}

#[cfg(test)]
mod valuation_row_accounting_tests {
    use super::{valuation_row_accounting_identity_holds, CashValuationSeriesRow};

    fn flat_row() -> CashValuationSeriesRow {
        CashValuationSeriesRow {
            positions: None,
            stable_mark_event_id: "run::mark:close-1".into(),
            source_row_id: "close-1".into(),
            source_identity: "provider:fixture:raw".into(),
            event_time_ns: "10".into(),
            available_time_ns: "11".into(),
            sequence_decimal: "1".into(),
            mark_price_atoms: "100".into(),
            cash_atoms: "1000".into(),
            position_quantity_atoms: "0".into(),
            position_basis_atoms: "0".into(),
            entry_fee_pool_atoms: "0".into(),
            market_value_atoms: "0".into(),
            receivable_atoms: "0".into(),
            unrealized_atoms: "0".into(),
            nav_atoms: "1000".into(),
            currency: "USD".into(),
            currency_source_identity: "resolver:fixture:USD".into(),
            price_scale: "2".into(),
            price_basis: "raw_tradable".into(),
            corporate_action_status: "none".into(),
        }
    }

    #[test]
    fn permits_exact_flat_nav_rows_and_rejects_inconsistent_flat_accounting() {
        let flat = flat_row();
        assert!(valuation_row_accounting_identity_holds(&flat));

        for (field, value) in [
            ("position_basis_atoms", "1"),
            ("entry_fee_pool_atoms", "1"),
            ("unrealized_atoms", "1"),
            ("market_value_atoms", "1"),
            ("nav_atoms", "1001"),
        ] {
            let mut invalid = flat.clone();
            match field {
                "position_basis_atoms" => invalid.position_basis_atoms = value.into(),
                "entry_fee_pool_atoms" => invalid.entry_fee_pool_atoms = value.into(),
                "unrealized_atoms" => invalid.unrealized_atoms = value.into(),
                "market_value_atoms" => invalid.market_value_atoms = value.into(),
                "nav_atoms" => invalid.nav_atoms = value.into(),
                _ => unreachable!(),
            }
            assert!(
                !valuation_row_accounting_identity_holds(&invalid),
                "flat row with altered {field} must be rejected"
            );
        }
    }

    #[test]
    fn preserves_existing_open_position_valuation_identity() {
        let mut invested = flat_row();
        invested.position_quantity_atoms = "2".into();
        invested.position_basis_atoms = "150".into();
        invested.market_value_atoms = "200".into();
        invested.unrealized_atoms = "50".into();
        invested.nav_atoms = "1200".into();
        assert!(valuation_row_accounting_identity_holds(&invested));
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CashFillLineageRow {
    pub target_timing: Option<Value>,
    pub fill_id: String,
    pub execution_source_row_id: String,
    pub destination_row_id: String,
    pub prior_capacity_source_row_id: String,
    pub prior_capacity_source_identity: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CashFillLineageArtifact {
    pub schema_version: &'static str,
    pub path: PathBuf,
    pub manifest_path: PathBuf,
    pub artifact_file_sha256: String,
    pub manifest_sha256: String,
    pub financial_artifact_sha256: String,
    pub row_count: u64,
}

pub fn write_cash_fill_lineage(
    published_root: &Path,
    run_id: &str,
    candidate_id: &str,
    input_key: &str,
    financial_artifact_sha256: &str,
    rows: &[CashFillLineageRow],
) -> Result<CashFillLineageArtifact, WriterError> {
    if rows.iter().any(|row| {
            row.fill_id.is_empty()
                || row.execution_source_row_id.is_empty()
                || row.destination_row_id.is_empty()
                || row.prior_capacity_source_row_id.is_empty()
                || row.prior_capacity_source_identity.is_empty()
        })
        || rows
            .iter()
            .map(|row| row.fill_id.as_str())
            .collect::<std::collections::HashSet<_>>()
            .len()
            != rows.len()
    {
        return Err(WriterError::Io {
            stage: "lineage_validate",
            message: "fill lineage requires unique fill IDs and complete sealed row identities"
                .into(),
        });
    }
    let path = published_root.join("cash_fill_lineage.v1.parquet");
    let manifest_path = published_root.join("cash_fill_lineage.v1.manifest.json");
    if path.exists() || manifest_path.exists() {
        return Err(WriterError::FinalCollision);
    }
    let stage_dir = tempfile::Builder::new()
        .prefix(".cash_fill_lineage.v1.stage-")
        .tempdir_in(published_root)
        .map_err(|error| CashFinancialArtifactWriter::io_error("lineage_stage_create", error))?;
    let stage_path = stage_dir.path().join("cash_fill_lineage.v1.parquet");
    let values = rows
        .iter()
        .map(|row| {
            BTreeMap::from([
                ("fill_id".into(), Value::String(row.fill_id.clone())),
                ("target_timing_json".into(), row.target_timing.as_ref().map(|value| Value::String(value.to_string())).unwrap_or(Value::Null)),
                (
                    "execution_source_row_id".into(),
                    Value::String(row.execution_source_row_id.clone()),
                ),
                (
                    "destination_row_id".into(),
                    Value::String(row.destination_row_id.clone()),
                ),
                (
                    "prior_capacity_source_row_id".into(),
                    Value::String(row.prior_capacity_source_row_id.clone()),
                ),
                (
                    "prior_capacity_source_identity".into(),
                    Value::String(row.prior_capacity_source_identity.clone()),
                ),
            ])
        })
        .collect::<Vec<_>>();
    let mut writer = SharedResultTableWriter::create(&stage_path, "cash_fill_lineage", &values)
        .map_err(|message| WriterError::Io {
            stage: "lineage_create",
            message,
        })?;
    writer.append(&values).map_err(|message| WriterError::Io {
        stage: "lineage_append",
        message,
    })?;
    writer.finish().map_err(|message| WriterError::Io {
        stage: "lineage_finish",
        message,
    })?;
    sync_file(&stage_path)
        .map_err(|error| CashFinancialArtifactWriter::io_error("lineage_sync", error))?;
    let artifact_file_sha256 = sha256_file(&stage_path)
        .map_err(|error| CashFinancialArtifactWriter::io_error("lineage_hash", error))?;
    let manifest = json!({
        "schema_version": CASH_FILL_LINEAGE_SCHEMA,
        "run_id": run_id,
        "candidate_id": candidate_id,
        "input_key": input_key,
        "financial_artifact_sha256": financial_artifact_sha256,
        "artifact_file_sha256": artifact_file_sha256,
        "row_count": rows.len(),
        "artifact_path": path.file_name().and_then(|s|s.to_str()),
    });
    let manifest_bytes = serde_json::to_vec_pretty(&manifest).map_err(|error| WriterError::Io {
        stage: "lineage_manifest_encode",
        message: error.to_string(),
    })?;
    let manifest_temp = write_synced_named_temp(published_root, &manifest_bytes)
        .map_err(|error| CashFinancialArtifactWriter::io_error("lineage_manifest_write", error))?;
    let manifest_sha256 = Sha256::digest(&manifest_bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    if path.exists() || manifest_path.exists() {
        return Err(WriterError::FinalCollision);
    }
    fs::rename(&stage_path, &path)
        .map_err(|error| CashFinancialArtifactWriter::io_error("lineage_publish", error))?;
    if let Err(error) = persist_manifest_noclobber(manifest_temp, &manifest_path) {
        let _ = fs::remove_file(&path);
        return Err(CashFinancialArtifactWriter::io_error(
            "lineage_manifest_publish",
            error.error,
        ));
    }
    Ok(CashFillLineageArtifact {
        schema_version: CASH_FILL_LINEAGE_SCHEMA,
        path,
        manifest_path,
        artifact_file_sha256,
        manifest_sha256,
        financial_artifact_sha256: financial_artifact_sha256.to_string(),
        row_count: rows.len() as u64,
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WriterError {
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
    CountMismatch {
        expected: u64,
        actual: u64,
    },
    Io {
        stage: &'static str,
        message: String,
    },
    Poisoned {
        stage: &'static str,
    },
}

pub struct CashFinancialArtifactWriter {
    config: WriterConfig,
    stage_rows_path: PathBuf,
    table_writer: Option<SharedResultTableWriter>,
    cancelled: bool,
    poisoned: Option<WriterError>,
    rows_written: u64,
    bytes_written: u64,
    next_event_order: Option<u64>,
    pending_rows: Vec<(BTreeMap<String, Value>, usize)>,
    pending_bytes: usize,
    source_digest: Option<CanonicalEventDigest>,
    summary_only: bool,
}

impl CashFinancialArtifactWriter {
    pub fn open(config: WriterConfig) -> Result<Self, WriterError> {
        Self::open_with_retention(config, false)
    }

    pub fn open_with_retention(
        config: WriterConfig,
        summary_only: bool,
    ) -> Result<Self, WriterError> {
        if config.page_cap == 0 || config.page_cap > ROW_GROUP_MAX_ROWS {
            return Err(WriterError::InvalidPageCap {
                requested: config.page_cap,
            });
        }
        if config.byte_cap == 0 || config.byte_cap > ROW_GROUP_MAX_BYTES {
            return Err(WriterError::InvalidByteCap);
        }
        if config.stage_root.exists() {
            return Err(WriterError::StageCollision);
        }
        if config.final_root.exists() {
            return Err(WriterError::FinalCollision);
        }
        fs::create_dir_all(&config.stage_root)
            .map_err(|error| Self::io_error("stage_create", error))?;
        let stage_rows_path = config.stage_root.join("cash_financial_events.v1.parquet");
        let table_writer = if summary_only {
            None
        } else {
            Some(
                SharedResultTableWriter::create(&stage_rows_path, "cash_financial_events", &[])
                    .map_err(|message| WriterError::Io {
                        stage: "parquet_create",
                        message,
                    })?,
            )
        };
        Ok(Self {
            config,
            stage_rows_path,
            table_writer,
            summary_only,
            cancelled: false,
            poisoned: None,
            rows_written: 0,
            bytes_written: 0,
            next_event_order: None,
            pending_rows: Vec::new(),
            pending_bytes: 0,
            source_digest: None,
        })
    }

    pub fn append_batch(&mut self, rows: &[CashFinancialEventRow]) -> Result<(), WriterError> {
        self.ensure_writable()?;
        if rows.is_empty() {
            return Ok(());
        }
        if rows.len() > self.config.page_cap as usize {
            return Err(WriterError::BatchTooLarge {
                rows: rows.len() as u32,
                bytes: rows.iter().map(CashFinancialEventRow::encoded_bytes).sum(),
            });
        }
        let batch_bytes = rows
            .iter()
            .map(CashFinancialEventRow::encoded_bytes)
            .try_fold(0usize, |total, bytes| total.checked_add(bytes))
            .ok_or(WriterError::BatchTooLarge {
                rows: rows.len() as u32,
                bytes: usize::MAX,
            })?;
        if batch_bytes > self.config.byte_cap {
            return Err(WriterError::BatchTooLarge {
                rows: rows.len() as u32,
                bytes: batch_bytes,
            });
        }
        let mut expected = self.next_event_order.unwrap_or(rows[0].event_order);
        for row in rows {
            if row.event_order != expected {
                return Err(WriterError::RowOrder {
                    expected,
                    actual: row.event_order,
                });
            }
            expected = expected.checked_add(1).ok_or(WriterError::RowOrder {
                expected,
                actual: row.event_order,
            })?;
        }
        let row_bytes = rows
            .iter()
            .map(CashFinancialEventRow::encoded_bytes)
            .collect::<Vec<_>>();
        let pending_byte_cap = self.config.byte_cap.min(ROW_GROUP_MAX_BYTES);
        if !self.summary_only {
            for (row, row_bytes) in rows.iter().zip(row_bytes.iter().copied()) {
                if row_bytes > pending_byte_cap {
                    return Err(WriterError::BatchTooLarge {
                        rows: 1,
                        bytes: row_bytes,
                    });
                }
                let would_exceed_bytes =
                    self.pending_bytes
                        .checked_add(row_bytes)
                        .ok_or(WriterError::Poisoned {
                            stage: "pending_bytes",
                        })?
                        > pending_byte_cap;
                if would_exceed_bytes && !self.pending_rows.is_empty() {
                    self.flush_pending_rows()?;
                }
                self.pending_rows.push((row_values(row), row_bytes));
                self.pending_bytes =
                    self.pending_bytes
                        .checked_add(row_bytes)
                        .ok_or(WriterError::Poisoned {
                            stage: "pending_bytes",
                        })?;
                if self.pending_rows.len() >= self.config.page_cap as usize {
                    self.flush_pending_rows()?;
                }
            }
        }
        self.rows_written = self
            .rows_written
            .checked_add(rows.len() as u64)
            .ok_or(WriterError::Poisoned { stage: "row_count" })?;
        self.bytes_written = self
            .bytes_written
            .checked_add(batch_bytes as u64)
            .ok_or(WriterError::Poisoned { stage: "row_bytes" })?;
        self.next_event_order = Some(expected);
        Ok(())
    }

    pub fn cancel(&mut self) {
        self.cancelled = true;
        self.write_diagnostic("cancelled");
    }

    fn validate_source_complete(&mut self) -> Result<(), WriterError> {
        if let Some(failure) = self.poisoned.clone() {
            return Err(failure);
        }
        if self.cancelled {
            return Err(WriterError::Cancelled);
        }
        if self.rows_written != self.config.expected_financial_count {
            self.write_diagnostic("count_mismatch");
            return Err(WriterError::CountMismatch {
                expected: self.config.expected_financial_count,
                actual: self.rows_written,
            });
        }
        if let Some(digest) = &self.source_digest {
            if digest.finish() != self.config.expected_financial_digest {
                self.write_diagnostic("financial_digest_mismatch");
                self.poisoned = Some(WriterError::Poisoned {
                    stage: "financial_digest",
                });
                return Err(WriterError::Poisoned {
                    stage: "financial_digest",
                });
            }
        }
        Ok(())
    }

    /// Same source count/digest checks; Summary never opens a Parquet writer.
    pub fn finish_summary(mut self) -> Result<Value, WriterError> {
        if !self.summary_only {
            return Err(WriterError::Poisoned { stage: "retention" });
        }
        self.validate_source_complete()?;
        if self.rows_written > 0 && self.source_digest.is_none() {
            return Err(WriterError::Poisoned {
                stage: "summary_source_digest",
            });
        }
        let manifest = json!({"schema_version":CASH_FINANCIAL_EVENTS_SCHEMA,
            "run_id":self.config.run_id,"candidate_id":self.config.candidate_id,
            "financial_event_count":self.rows_written,"financial_digest":self.config.expected_financial_digest,
            "model_key":self.config.provenance.model_key,"input_key":self.config.provenance.input_key,
            "window_key":self.config.provenance.window_key,"seed_key":self.config.provenance.seed_key,
            "build_key":self.config.provenance.build_key,"account_scope":self.config.provenance.account_scope,
            "cost_scope":self.config.provenance.cost_scope,"reservation_scope":self.config.provenance.reservation_scope,
            "result_materialization":"summary_only","detail_available":false,
            "artifact_path":null,"artifact_file_sha256":null,"row_count":0,"row_bytes":0,
            "source_payload_bytes":self.bytes_written});
        let path = self
            .config
            .stage_root
            .join("cash_financial_events.v1.manifest.json");
        fs::write(
            &path,
            serde_json::to_vec_pretty(&manifest).map_err(|error| WriterError::Io {
                stage: "manifest_encode",
                message: error.to_string(),
            })?,
        )
        .map_err(|error| Self::io_error("manifest_write", error))?;
        let digest = sha256_file(&path).map_err(|error| Self::io_error("manifest_hash", error))?;
        if self.config.final_root.exists() {
            return Err(WriterError::FinalCollision);
        }
        if let Some(parent) = self.config.final_root.parent() {
            fs::create_dir_all(parent).map_err(|error| Self::io_error("final_parent", error))?;
        }
        fs::rename(&self.config.stage_root, &self.config.final_root)
            .map_err(|error| Self::io_error("publish_rename", error))?;
        Ok(
            json!({"manifest":manifest,"manifest_path":crate::native_paths::key(&self.config.final_root.join("cash_financial_events.v1.manifest.json")),
            "manifest_sha256":digest}),
        )
    }

    pub fn finish(mut self) -> Result<CashArtifactManifest, WriterError> {
        if self.summary_only {
            return Err(WriterError::Poisoned { stage: "retention" });
        }
        self.validate_source_complete()?;
        self.flush_pending_rows()?;
        let table_writer = self
            .table_writer
            .take()
            .ok_or(WriterError::AlreadyPublished)?;
        table_writer.finish().map_err(|message| WriterError::Io {
            stage: "parquet_finish",
            message,
        })?;
        let artifact_file_sha256 = sha256_file(&self.stage_rows_path)
            .map_err(|error| Self::io_error("parquet_hash", error))?;
        // Store the locator consumers will use after the stage directory is
        // atomically renamed into its published location.
        let artifact_path = self
            .config
            .final_root
            .join("cash_financial_events.v1.parquet");
        let manifest_path = self
            .config
            .stage_root
            .join("cash_financial_events.v1.manifest.json");
        let manifest = json!({
            "schema_version": CASH_FINANCIAL_EVENTS_SCHEMA,
            "run_id": self.config.run_id,
            "candidate_id": self.config.candidate_id,
            "financial_event_count": self.rows_written,
            "financial_digest": self.config.expected_financial_digest,
            "artifact_file_sha256": artifact_file_sha256,
            "model_key": self.config.provenance.model_key,
            "input_key": self.config.provenance.input_key,
            "window_key": self.config.provenance.window_key,
            "seed_key": self.config.provenance.seed_key,
            "build_key": self.config.provenance.build_key,
            "account_scope": self.config.provenance.account_scope,
            "cost_scope": self.config.provenance.cost_scope,
            "reservation_scope": self.config.provenance.reservation_scope,
            "row_count": self.rows_written,
            "row_bytes": self.bytes_written,
            "detail_available": true,
            "artifact_path": artifact_path.file_name().and_then(|s|s.to_str()),
        });
        let manifest_bytes =
            serde_json::to_vec_pretty(&manifest).map_err(|error| WriterError::Io {
                stage: "manifest_encode",
                message: error.to_string(),
            })?;
        fs::write(&manifest_path, manifest_bytes)
            .map_err(|error| Self::io_error("manifest_write", error))?;
        if self.config.final_root.exists() {
            self.write_diagnostic("final_collision");
            return Err(WriterError::FinalCollision);
        }
        if let Some(parent) = self.config.final_root.parent() {
            fs::create_dir_all(parent).map_err(|error| Self::io_error("final_parent", error))?;
        }
        fs::rename(&self.config.stage_root, &self.config.final_root)
            .map_err(|error| Self::io_error("publish_rename", error))?;
        Ok(CashArtifactManifest {
            schema_version: CASH_FINANCIAL_EVENTS_SCHEMA,
            run_id: self.config.run_id,
            candidate_id: self.config.candidate_id,
            financial_event_count: self.rows_written,
            financial_digest: self.config.expected_financial_digest,
            artifact_file_sha256,
            provenance: self.config.provenance,
            detail_available: true,
            row_count: self.rows_written,
            row_bytes: self.bytes_written,
            published_root: self.config.final_root.clone(),
            artifact_path,
        })
    }

    pub fn in_memory_row_count(&self) -> usize {
        self.pending_rows.len()
    }
    pub fn in_memory_byte_count(&self) -> usize {
        self.pending_bytes
    }
    pub fn rows_written(&self) -> u64 {
        self.rows_written
    }
    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }
    pub fn stage_root(&self) -> &Path {
        &self.config.stage_root
    }
    pub fn final_root(&self) -> &Path {
        &self.config.final_root
    }

    fn ensure_writable(&self) -> Result<(), WriterError> {
        if let Some(failure) = &self.poisoned {
            return Err(failure.clone());
        }
        if self.cancelled {
            return Err(WriterError::Cancelled);
        }
        if self.table_writer.is_none() && !self.summary_only {
            return Err(WriterError::AlreadyPublished);
        }
        Ok(())
    }
    fn flush_pending_rows(&mut self) -> Result<(), WriterError> {
        if self.pending_rows.is_empty() {
            return Ok(());
        }
        let pending = std::mem::take(&mut self.pending_rows);
        let chunk_bytes = pending
            .iter()
            .map(|(_, bytes)| *bytes)
            .try_fold(0usize, |total, bytes| total.checked_add(bytes))
            .ok_or(WriterError::Poisoned {
                stage: "pending_bytes",
            })?;
        let chunk = pending.into_iter().map(|(row, _)| row).collect::<Vec<_>>();
        self.pending_bytes =
            self.pending_bytes
                .checked_sub(chunk_bytes)
                .ok_or(WriterError::Poisoned {
                    stage: "pending_bytes",
                })?;
        let writer = self
            .table_writer
            .as_mut()
            .ok_or(WriterError::AlreadyPublished)?;
        if let Err(message) = writer.append(&chunk) {
            let failure = WriterError::Io {
                stage: "parquet_append",
                message,
            };
            self.poisoned = Some(failure.clone());
            return Err(failure);
        }
        Ok(())
    }
    fn write_diagnostic(&self, code: &str) {
        let _ = fs::write(
            self.config.stage_root.join("diagnostic.txt"),
            format!("stage=writer\ncode={code}\n"),
        );
    }
    fn io_error(stage: &'static str, error: std::io::Error) -> WriterError {
        WriterError::Io {
            stage,
            message: error.to_string(),
        }
    }
}

fn row_values(row: &CashFinancialEventRow) -> BTreeMap<String, Value> {
    let mut values = BTreeMap::new();
    values.insert(
        "stable_event_id".into(),
        Value::String(row.stable_event_id.clone()),
    );
    values.insert("event_order".into(), Value::from(row.event_order));
    values.insert(
        "fill_id".into(),
        row.fill_id
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    values.insert("event_kind".into(), Value::String(row.event_kind.clone()));
    values.insert(
        "effective_time_decimal".into(),
        Value::String(row.effective_time_decimal.clone()),
    );
    values.insert(
        "sequence_decimal".into(),
        Value::String(row.sequence_decimal.clone()),
    );
    values.insert(
        "canonical_payload".into(),
        Value::String(row.canonical_payload.clone()),
    );
    values
}

fn sync_file(path: &Path) -> std::io::Result<()> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)?
        .sync_all()
}

fn write_synced_new_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

#[cfg(windows)]
fn windows_io_path(path: &Path) -> PathBuf {
    use std::path::{Component, Prefix};
    let text = path.as_os_str().to_string_lossy();
    if text.starts_with(r"\\?\") || text.starts_with(r"\\.\") {
        return path.to_path_buf();
    }
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else if let Ok(cwd) = std::env::current_dir() {
        cwd.join(path)
    } else {
        return path.to_path_buf();
    };
    let mut normalized = PathBuf::new();
    for component in abs.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    let normalized_text = normalized.to_string_lossy();
    match normalized.components().next() {
        Some(Component::Prefix(prefix)) => match prefix.kind() {
            Prefix::Verbatim(_)
            | Prefix::VerbatimUNC(_, _)
            | Prefix::VerbatimDisk(_)
            | Prefix::DeviceNS(_) => normalized,
            Prefix::UNC(_, _) => {
                let stripped = normalized_text.trim_start_matches('\\');
                PathBuf::from(format!(r"\\?\UNC\{stripped}"))
            }
            Prefix::Disk(_) => PathBuf::from(format!(r"\\?\{normalized_text}")),
        },
        _ => normalized,
    }
}

#[cfg(not(windows))]
fn windows_io_path(path: &Path) -> PathBuf {
    path.to_path_buf()
}

fn write_synced_named_temp(dir: &Path, bytes: &[u8]) -> std::io::Result<tempfile::NamedTempFile> {
    let io_dir = windows_io_path(dir);
    let mut temp = tempfile::NamedTempFile::new_in(&io_dir)?;
    temp.write_all(bytes)?;
    temp.as_file().sync_all()?;
    Ok(temp)
}

fn persist_manifest_noclobber(
    temp: tempfile::NamedTempFile,
    manifest_path: &Path,
) -> Result<File, tempfile::PersistError> {
    temp.persist_noclobber(windows_io_path(manifest_path))
}

fn sha256_file(path: &Path) -> std::io::Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    let digest = hasher.finalize();
    Ok(digest.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Bounded display projection of the same committed reducer events. Canonical event bytes never change.
#[expect(clippy::too_many_arguments, reason = "Keep the independent evidence and economic identity inputs explicit at the artifact boundary")]
pub fn write_cash_execution_projection(
    source: &crate::cash_event_sink::CashEventSink,
    published_root: &Path,
    run_id: &str,
    candidate_id: &str,
    input_key: &str,
    financial_digest: &str,
    financial_hash: Option<&str>,
    summary_only: bool,
) -> Result<Value, WriterError> {
    let path = published_root.join("cash_execution_projection.v1.parquet");
    let manifest_path = published_root.join("cash_execution_projection.v1.manifest.json");
    let (temporary, stage, mut writer) = if summary_only {
        (None, PathBuf::new(), None)
    } else {
        if path.exists() || manifest_path.exists() {
            return Err(WriterError::FinalCollision);
        }
        let temp_dir = tempfile::Builder::new()
            .prefix(".cash_execution_projection.v1.stage-")
            .tempdir_in(published_root)
            .map_err(|error| CashFinancialArtifactWriter::io_error("projection_temp", error))?;
        let stage = temp_dir
            .path()
            .join("cash_execution_projection.v1.parquet");
        let w = SharedResultTableWriter::create(&stage, "cash_execution_projection", &[]).map_err(
            |message| WriterError::Io {
                stage: "projection_create",
                message,
            },
        )?;
        (Some(temp_dir), stage, Some(w))
    };
    let mut cursor = 0u64;
    let mut ordinal = 0u64;
    let mut available = true;
    let mut active_by_instrument: BTreeMap<String, Value> = BTreeMap::new();
    let mut completed = 0u64;
    let mut winning = 0u64;
    let mut total_net = 0i64;
    let mut pending = Vec::new();
    let mut emit = |kind: &str, value: &Value| -> Result<(), WriterError> {
        ordinal = ordinal.checked_add(1).ok_or(WriterError::Poisoned {
            stage: "projection_count",
        })?;
        if let Some(writer) = &mut writer {
            pending.push(BTreeMap::from([
                ("Backtest_id".into(), json!(candidate_id)),
                ("record_order".into(), json!(ordinal)),
                ("record_kind".into(), json!(kind)),
                (
                    "event_id".into(),
                    value.get("event_id").cloned().unwrap_or(Value::Null),
                ),
                (
                    "order_id".into(),
                    value.get("order_id").cloned().unwrap_or(Value::Null),
                ),
                (
                    "fill_id".into(),
                    value.get("fill_id").cloned().unwrap_or(Value::Null),
                ),
                (
                    "cycle_id".into(),
                    value.get("cycle_id").cloned().unwrap_or(Value::Null),
                ),
                ("projection_json".into(), json!(value.to_string())),
            ]));
            if pending.len() >= 512 {
                writer.append(&pending).map_err(|message| WriterError::Io {
                    stage: "projection_append",
                    message,
                })?;
                pending.clear();
            }
        }
        Ok(())
    };
    loop {
        let page = source
            .stream_display_projection(cursor, 1024)
            .map_err(|error| WriterError::Io {
                stage: "projection_source",
                message: error.to_string(),
            })?;
        if page.is_empty() {
            break;
        }
        for (next, _, metadata) in page {
            cursor = next;
            let Some(value) = metadata else {
                available = false;
                continue;
            };
            if value["schema_version"] != "cash_execution_projection.v1" {
                return Err(WriterError::Poisoned {
                    stage: "projection_schema",
                });
            }
            let atom = |key: &str| -> Result<i64, WriterError> {
                value[key]
                    .as_str()
                    .and_then(|text| text.parse().ok())
                    .ok_or(WriterError::Poisoned {
                        stage: "projection_atoms",
                    })
            };
            let kind = value["event_kind"].as_str().ok_or(WriterError::Poisoned {
                stage: "projection_kind",
            })?;
            if value["order"].is_object() {
                emit("order", &value)?;
            }
            let instrument = value["instrument"].as_str().ok_or(WriterError::Poisoned { stage: "projection_instrument" })?.to_string();
            let mut active = active_by_instrument.remove(&instrument);
            if kind == "fill" {
                emit("fill", &value)?;
                if available {
                    let cycle = value["cycle_id"].as_str().ok_or(WriterError::Poisoned {
                        stage: "projection_cycle",
                    })?;
                    if active.is_none() {
                        active = Some(
                            json!({"cycle_id":cycle,"entry_time_ns":value["event_time_ns"],
                        "exit_time_ns":null,"completed":false,"net_realized_atoms":"0","fees_atoms":"0",
                        "position_quantity_atoms":value["position_quantity_atoms"],"position_basis_atoms":value["position_basis_atoms"],
                        "instrument":value["instrument"],"currency":value["currency"],"money_scale":value["money_scale"],
                        "price_scale":value["price_scale"],"quantity_scale":value["quantity_scale"],"unrealized_pnl_atoms":null,"total_pnl_atoms":null}),
                        );
                    }
                    let record = active.as_mut().unwrap();
                    if record["cycle_id"] != cycle {
                        return Err(WriterError::Poisoned {
                            stage: "projection_cycle_identity",
                        });
                    }
                    for (target, source) in [
                        ("net_realized_atoms", "realized_delta_atoms"),
                        ("fees_atoms", "fee_atoms"),
                    ] {
                        let old = record[target]
                            .as_str()
                            .and_then(|text| text.parse::<i64>().ok())
                            .ok_or(WriterError::Poisoned {
                                stage: "projection_atoms",
                            })?;
                        record[target] = json!(old
                            .checked_add(atom(source)?)
                            .ok_or(WriterError::Poisoned {
                                stage: "projection_sum"
                            })?
                            .to_string());
                    }
                    record["position_quantity_atoms"] = value["position_quantity_atoms"].clone();
                    record["position_basis_atoms"] = value["position_basis_atoms"].clone();
                    if value["completed"] == true {
                        if value["closed_cycle_id"] != cycle {
                            return Err(WriterError::Poisoned {
                                stage: "projection_closed_cycle",
                            });
                        }
                        record["completed"] = json!(true);
                        record["exit_time_ns"] = value["event_time_ns"].clone();
                        record["event_id"] = value["event_id"].clone();
                        record["fill_id"] = value["fill_id"].clone();
                        record["order_id"] = value["order_id"].clone();
                        record["unrealized_pnl_atoms"] = json!("0");
                        record["total_pnl_atoms"] = record["net_realized_atoms"].clone();
                        let closed = active.take().unwrap();
                        let net = closed["net_realized_atoms"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .map_err(|_| WriterError::Poisoned {
                                stage: "projection_atoms",
                            })?;
                        total_net = total_net.checked_add(net).ok_or(WriterError::Poisoned {
                            stage: "projection_sum",
                        })?;
                        completed += 1;
                        if net > 0 {
                            winning += 1;
                        }
                        emit("completed_cycle", &closed)?;
                    }
                }
            }
            if let Some(record) = &mut active {
                if record["cycle_id"] != value["active_cycle_id"] {
                    return Err(WriterError::Poisoned {
                        stage: "projection_active_cycle",
                    });
                }
                record["position_quantity_atoms"] = value["position_quantity_atoms"].clone();
                record["position_basis_atoms"] = value["position_basis_atoms"].clone();
                if value["valuation"]["available"] == true {
                    let unrealized = value["valuation"]["unrealized_pnl_atoms"]
                        .as_str()
                        .and_then(|text| text.parse::<i64>().ok())
                        .ok_or(WriterError::Poisoned {
                            stage: "projection_valuation",
                        })?;
                    let net = record["net_realized_atoms"]
                        .as_str()
                        .and_then(|text| text.parse::<i64>().ok())
                        .ok_or(WriterError::Poisoned {
                            stage: "projection_atoms",
                        })?;
                    record["unrealized_pnl_atoms"] = json!(unrealized.to_string());
                    record["total_pnl_atoms"] = json!(net
                        .checked_add(unrealized)
                        .ok_or(WriterError::Poisoned {
                            stage: "projection_total"
                        })?
                        .to_string());
                    record["valuation_unavailable_reason"] = Value::Null;
                } else {
                    record["unrealized_pnl_atoms"] = Value::Null;
                    record["total_pnl_atoms"] = Value::Null;
                    record["valuation_unavailable_reason"] = value["valuation"]["reason"].clone();
                }
            }
            if let Some(record) = active { active_by_instrument.insert(instrument, record); }
        }
    }
    let open_count = active_by_instrument.len() as u64;
    for active in active_by_instrument.values() {
        emit("open_cycle", active)?;
    }
    if !available {
        return Ok(json!({"available":false,"reason":"original_reducer_projection_unavailable"}));
    }
    let stats = json!({"available":true,"completed_count":completed,"open_count":open_count,"winning_count":winning,
        "completed_net_realized_atoms":total_net.to_string(),"net_source":"original_cash_reducer_realized_delta_including_allocated_entry_and_exit_fees.v1"});
    if summary_only {
        return Ok(
            json!({"available":true,"row_count":ordinal,"trade_summary":stats,"detail_available":false}),
        );
    }
    if !pending.is_empty() {
        writer
            .as_mut()
            .ok_or(WriterError::Poisoned {
                stage: "projection_writer",
            })?
            .append(&pending)
            .map_err(|message| WriterError::Io {
                stage: "projection_append",
                message,
            })?;
    }
    writer
        .take()
        .ok_or(WriterError::Poisoned {
            stage: "projection_writer",
        })?
        .finish()
        .map_err(|message| WriterError::Io {
            stage: "projection_finish",
            message,
        })?;
    sync_file(&stage)
        .map_err(|error| CashFinancialArtifactWriter::io_error("projection_sync", error))?;
    let digest = sha256_file(&stage)
        .map_err(|error| CashFinancialArtifactWriter::io_error("projection_hash", error))?;
    let manifest = json!({"schema_version":"cash_execution_projection.v1","run_id":run_id,"candidate_id":candidate_id,
        "input_key":input_key,"financial_digest":financial_digest,"financial_artifact_sha256":financial_hash,
        "artifact_path":path.file_name().and_then(|s|s.to_str()),"artifact_file_sha256":digest,"row_count":ordinal,"trade_summary":stats});
    let bytes = serde_json::to_vec_pretty(&manifest).map_err(|error| WriterError::Io {
        stage: "projection_manifest",
        message: error.to_string(),
    })?;
    let manifest_temp = write_synced_named_temp(published_root, &bytes)
        .map_err(|error| CashFinancialArtifactWriter::io_error("projection_manifest", error))?;
    let manifest_sha256 = Sha256::digest(&bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    if path.exists() || manifest_path.exists() {
        return Err(WriterError::FinalCollision);
    }
    fs::rename(&stage, &path)
        .map_err(|error| CashFinancialArtifactWriter::io_error("projection_publish", error))?;
    if let Err(error) = persist_manifest_noclobber(manifest_temp, &manifest_path) {
        let _ = fs::remove_file(&path);
        return Err(CashFinancialArtifactWriter::io_error(
            "projection_manifest_publish",
            error.error,
        ));
    }
    drop(temporary);
    Ok(
        json!({"available":true,"trade_summary":stats,"artifact":{"schema_version":"cash_execution_projection.v1","path":path,
        "manifest_path":manifest_path,"sha256":digest,"manifest_sha256":manifest_sha256,"row_count":ordinal,
        "financial_artifact_sha256":financial_hash}}),
    )
}

#[cfg(test)]
mod h14_atomic_publish_tests {
    use super::*;

    #[test]
    fn h14_streaming_sha256_matches_whole_buffer_digest() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("payload.bin");
        let payload: Vec<u8> = (0..(180 * 1024)).map(|i| ((i * 31) % 256) as u8).collect();
        fs::write(&path, &payload).unwrap();
        let expected: String = Sha256::digest(&payload)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(sha256_file(&path).unwrap(), expected);
    }

    #[test]
    fn h14_valuation_and_lineage_recover_cleanly_after_error_without_wedged_stage() {
        let tmp = tempfile::tempdir().unwrap();
        // Pre-populate legacy fixed `.stage` paths to prove unique temp staging
        // never wedges retries.
        fs::create_dir_all(tmp.path().join(".cash_valuation_series.v1.stage")).unwrap();
        fs::write(tmp.path().join(".cash_fill_lineage.v1.parquet.stage"), b"stale").unwrap();

        // Trigger validation error first (clean retry must succeed afterward).
        let bad_val = write_cash_valuation_series(
            tmp.path(),
            "",
            "c1",
            "req1",
            "rh",
            "bid",
            "sch",
            "vm",
            true,
            1,
            &[],
        );
        assert!(bad_val.is_err());

        let row = CashValuationSeriesRow {
            positions: None,
            stable_mark_event_id: "req1::mark:1".into(),
            source_row_id: "r1".into(),
            source_identity: "src".into(),
            event_time_ns: "1000000".into(),
            available_time_ns: "1000000".into(),
            sequence_decimal: "1".into(),
            mark_price_atoms: "100".into(),
            cash_atoms: "1000".into(),
            position_quantity_atoms: "0".into(),
            position_basis_atoms: "0".into(),
            entry_fee_pool_atoms: "0".into(),
            market_value_atoms: "0".into(),
            receivable_atoms: "0".into(),
            unrealized_atoms: "0".into(),
            nav_atoms: "1000".into(),
            currency: "USD".into(),
            currency_source_identity: "cur".into(),
            price_scale: "2".into(),
            price_basis: "raw_tradable".into(),
            corporate_action_status: "none".into(),
        };
        let val_art = write_cash_valuation_series(
            tmp.path(),
            "run1",
            "c1",
            "req1",
            "rh",
            "bid",
            "sch",
            "vm",
            true,
            1,
            &[row],
        )
        .unwrap();
        assert!(val_art.path.is_file());
        assert!(val_art.manifest_path.is_file());
        assert_eq!(sha256_file(&val_art.path).unwrap(), val_art.artifact_file_sha256);

        // Lineage: fail on duplicate fill_id first, then retry cleanly and verify atomic publish.
        let lineage_row = CashFillLineageRow {
            target_timing: None,
            fill_id: "fill-1".into(),
            execution_source_row_id: "exec-1".into(),
            destination_row_id: "dest-1".into(),
            prior_capacity_source_row_id: "cap-1".into(),
            prior_capacity_source_identity: "cap-src".into(),
        };
        assert!(write_cash_fill_lineage(
            tmp.path(),
            "run1",
            "c1",
            "ik",
            "fsha",
            &[lineage_row.clone(), lineage_row.clone()],
        )
        .is_err());

        let lin_art = write_cash_fill_lineage(
            tmp.path(),
            "run1",
            "c1",
            "ik",
            "fsha",
            &[lineage_row],
        )
        .unwrap();
        assert!(lin_art.path.is_file());
        assert!(lin_art.manifest_path.is_file());
        assert_eq!(sha256_file(&lin_art.path).unwrap(), lin_art.artifact_file_sha256);
    }

    #[test]
    fn h14_manifest_noclobber_handles_long_paths_and_rejects_collision() {
        let tmp = tempfile::tempdir().unwrap();
        let deep_dir = tmp
            .path()
            .join("segment_01_aaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            .join("segment_02_bbbbbbbbbbbbbbbbbbbbbbbbbbbb")
            .join("segment_03_cccccccccccccccccccccccccccc")
            .join("segment_04_dddddddddddddddddddddddddddd")
            .join("segment_05_eeeeeeeeeeeeeeeeeeeeeeeeeeee")
            .join("segment_06_ffffffffffffffffffffffffffff");
        fs::create_dir_all(windows_io_path(&deep_dir)).unwrap();
        let manifest_path = deep_dir.join("cash_execution_projection.v1.manifest.json");
        assert!(
            manifest_path.to_string_lossy().len() > 260,
            "regression test must exercise >260 char Windows MAX_PATH boundary"
        );
        let temp1 = write_synced_named_temp(&deep_dir, br#"{"ok":true}"#).unwrap();
        persist_manifest_noclobber(temp1, &manifest_path).unwrap();
        assert_eq!(
            fs::read(windows_io_path(&manifest_path)).unwrap(),
            br#"{"ok":true}"#
        );
        // Second publish to the same path must fail closed (no-clobber) without overwriting.
        let temp2 = write_synced_named_temp(&deep_dir, br#"{"ok":false}"#).unwrap();
        assert!(persist_manifest_noclobber(temp2, &manifest_path).is_err());
        assert_eq!(
            fs::read(windows_io_path(&manifest_path)).unwrap(),
            br#"{"ok":true}"#
        );
    }
}
