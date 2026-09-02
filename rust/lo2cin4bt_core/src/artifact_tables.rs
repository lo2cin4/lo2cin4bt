use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

#[derive(Clone, Copy, Debug)]
enum ColumnKind {
    Integer,
    Float,
    Bool,
    String,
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
        let columns = resolved_table_schema(table_key, exemplar_rows)?;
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
        })
    }

    pub(crate) fn append(&mut self, rows: &[BTreeMap<String, Value>]) -> Result<(), String> {
        if rows.is_empty() {
            return Ok(());
        }
        let batch = result_rows_record_batch(rows, &self.table_key, &self.columns)?;
        self.writer
            .as_mut()
            .ok_or_else(|| format!("shared result table is already closed: {}", self.table_key))?
            .write(&batch)
            .map_err(|exc| exc.to_string())
    }

    pub(crate) fn finish(mut self) -> Result<(), String> {
        self.writer
            .take()
            .ok_or_else(|| format!("shared result table is already closed: {}", self.table_key))?
            .close()
            .map_err(|exc| exc.to_string())?;
        Ok(())
    }
}

pub(crate) fn write_result_rows_parquet(
    path: &Path,
    rows: &[BTreeMap<String, Value>],
    table_key: &str,
) -> Result<(), String> {
    // Both export modes share the canonical UTF-8 schema and bounded row groups.
    // Polars' string-view Arrow metadata cannot be predicate-filtered by some
    // downstream Arrow readers; do not solve that by eager-reading whole files.
    let mut writer = SharedResultTableWriter::create(path, table_key, rows)?;
    for chunk in rows.chunks(8_192) {
        writer.append(chunk)?;
    }
    writer.finish()
}

fn infer_column_kind(rows: &[BTreeMap<String, Value>], column: &str) -> ColumnKind {
    if rows
        .iter()
        .any(|row| row.get(column).and_then(value_as_f64).is_some())
    {
        ColumnKind::Float
    } else if rows
        .iter()
        .any(|row| row.get(column).and_then(value_as_bool).is_some())
    {
        ColumnKind::Bool
    } else {
        ColumnKind::String
    }
}

fn resolved_table_schema(
    table_key: &str,
    rows: &[BTreeMap<String, Value>],
) -> Result<Vec<(String, ColumnKind)>, String> {
    let canonical = table_schema(table_key);
    if canonical.is_empty() {
        return Err(format!("unknown canonical result table: {table_key}"));
    }
    let mut columns = canonical
        .iter()
        .map(|(name, kind)| ((*name).to_string(), *kind))
        .collect::<Vec<_>>();
    let mut extensions = rows
        .iter()
        .flat_map(|row| row.keys())
        .filter(|column| !canonical.iter().any(|(name, _)| *name == column.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    extensions.sort();
    extensions.dedup();
    columns.extend(extensions.into_iter().map(|column| {
        let kind = infer_column_kind(rows, &column);
        (column, kind)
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
                        ColumnKind::Float => DataType::Float64,
                        ColumnKind::Bool => DataType::Boolean,
                        ColumnKind::String => DataType::Utf8,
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
                ColumnKind::Integer => Arc::new(Int64Array::from(
                    rows.iter()
                        .map(|row| row.get(name).and_then(Value::as_i64))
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
    use ColumnKind::{Float as F, Integer as I, String as S};
    match table_key {
        "composition_equity" => {
            return &[
                ("time_ms", I),
                ("equity", F),
                ("period_return", F),
                ("rebalance_fee", F),
                ("gross_transfer_notional", F),
                ("long_exposure", F),
                ("short_exposure", F),
                ("cash_weight", F),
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
        "composition_assets" => return &[("time_ms", I), ("asset", S), ("weight", F)],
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
        "composition_trade_attribution" => {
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
                ("net_pnl", F),
                ("scaled_new_entry_notional", F),
            ]
        }
        _ => (),
    }
    match table_key {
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
            ("Allocated_cost", ColumnKind::Float),
            ("Closed_trade_id", ColumnKind::String),
            ("Opened_trade_id", ColumnKind::String),
            ("Position_trade_id", ColumnKind::String),
        ],
        "asset_ledger_summary" => &[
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
    use polars::prelude::{ParquetReader, SerReader};
    use std::fs;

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
        let frame = ParquetReader::new(file).finish().unwrap();
        assert_eq!(frame.height(), 0);
        assert!(frame
            .get_column_names()
            .iter()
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

        let frame = ParquetReader::new(File::open(&path).unwrap())
            .finish()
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
