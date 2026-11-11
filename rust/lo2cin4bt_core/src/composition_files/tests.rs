use super::*;
use crate::composition::*;
use crate::timeline::*;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use parquet::arrow::ArrowWriter;
use serde_json::{json, Value};
use std::{fs::File, path::Path, sync::Arc};

fn reference(root: &Path, path: &Path, count: usize) -> FileRef {
    let mut file = File::open(path).unwrap();
    FileRef {
        relative_path: path
            .strip_prefix(root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/"),
        content_hash: io::digest(&mut file, &|| false).unwrap(),
        size_bytes: file.metadata().unwrap().len(),
        row_count: count,
        selected_rows: count,
    }
}

fn market_table(path: &Path, columns: Vec<(&str, ArrayRef)>) {
    let fields = columns
        .iter()
        .map(|(name, a)| Field::new(*name, a.data_type().clone(), false))
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns.into_iter().map(|(_, a)| a).collect(),
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn strings(v: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(v.to_vec()))
}
fn integers(v: Vec<i64>) -> ArrayRef {
    Arc::new(Int64Array::from(v))
}

pub(super) fn fixture(root: &Path, run: &str, returns: [f64; 4]) -> SavedSource {
    let candidate = "example:single_backtest:fixed";
    let dir = root
        .join("run_snapshots")
        .join(run)
        .join("managed_artifacts");
    std::fs::create_dir_all(&dir).unwrap();
    let dates = ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"];
    let summary = run_timeline_accounting(TimelineAccountingInput {
        config: TimelineAccountingConfig::default(),
        checkpoints: dates
            .iter()
            .enumerate()
            .map(|(i, date)| TimelineCheckpointInput {
                date: (*date).into(),
                phase: "close".into(),
                returns: BTreeMap::from([("A".into(), returns[i])]),
                actions: if i == 0 || i == 3 {
                    vec![TimelineActionInput {
                        action: "set_target_weights".into(),
                        target_weights: BTreeMap::from([(
                            "A".into(),
                            if i == 0 { 1.0 } else { 0.0 },
                        )]),
                        reason: None,
                    }]
                } else {
                    vec![]
                },
            })
            .collect(),
    })
    .unwrap();
    let mut tables = BTreeMap::new();
    for (role, mut rows) in [
        (
            "execution_equity_curve",
            summary.result_tables.execution_equity_curve,
        ),
        (
            "asset_trade_ledger",
            summary.result_tables.asset_trade_ledger,
        ),
        ("asset_fill_ledger", summary.result_tables.asset_fill_ledger),
        ("asset_pnl_ledger", summary.result_tables.asset_pnl_ledger),
        (
            "asset_ledger_summary",
            summary.result_tables.asset_ledger_summary,
        ),
    ] {
        for row in &mut rows {
            row.insert("Backtest_id".into(), json!(candidate));
        }
        let path = dir.join(format!("{role}.parquet"));
        crate::artifact_tables::write_result_rows_parquet(&path, &rows, role).unwrap();
        tables.insert(role.into(), reference(root, &path, rows.len()));
    }
    let opens = dates
        .iter()
        .map(|date| {
            chrono::DateTime::parse_from_rfc3339(&format!("{date}T00:00:00Z"))
                .unwrap()
                .timestamp_millis()
        })
        .collect::<Vec<_>>();
    let closes = opens.iter().map(|t| t + 86400000).collect::<Vec<_>>();
    let path = dir.join("execution_rows.parquet");
    market_table(
        &path,
        vec![
            ("execution_stream_id", strings(&["daily"; 4])),
            ("symbol", strings(&["A"; 4])),
            ("session_label", strings(&dates)),
            ("event_timestamp", integers(closes.clone())),
            ("available_timestamp", integers(closes.clone())),
        ],
    );
    tables.insert("execution_rows".into(), reference(root, &path, 4));
    let path = dir.join("session_windows.parquet");
    market_table(
        &path,
        vec![
            ("calendar_id", strings(&["CRYPTO_24_7"; 4])),
            ("session_label", strings(&dates)),
            ("open_timestamp", integers(opens)),
            ("close_timestamp", integers(closes)),
        ],
    );
    tables.insert("session_windows".into(), reference(root, &path, 4));
    SavedSource {
        identity: SourceIdentity {
            run_id: run.into(),
            candidate_id: candidate.into(),
            result_hash: "a".repeat(64),
            parameter_hash: "b".repeat(64),
            data_version: "sealed-fixture".into(),
        },
        weight_bps: 5000,
        valuation_currency: "USD".into(),
        period_seconds: 86400,
        calendar_id: "CRYPTO_24_7".into(),
        execution_stream_id: "daily".into(),
        symbols: vec!["A".into()],
        daily: true,
        tables,
        cash: None,
        perpetual: None,
    }
}

fn request(root: &Path) -> CompositionFileRequest {
    CompositionFileRequest {
        schema_version: super::CONTRACT.into(),
        app_root: root.into(),
        run_id: "combined".into(),
        config: CompositionConfig {
            schema_version: crate::composition::CONTRACT.into(),
            mode: AllocationMode::InitialOnly,
            rebalance_schedule: None,
            rebalance_fee_bps: 0,
            risk_free_rate_annual: 0.04,
            rolling_window: 3,
            rolling_pairs: vec![[0, 1]],
            valuation_mode: ValuationMode::UnconvertedReturnIndex,
        },
        sources: vec![
            fixture(root, "source_a", [0., 0.2, 0., 0.]),
            fixture(root, "source_b", [0., -0.2, 0.25, 0.]),
        ],
    }
}

#[test]
fn complete_saved_sources_roundtrip_and_same_hand_calculated_curve() {
    let temp = tempfile::tempdir().unwrap();
    let request = request(temp.path());
    let result = run_composition_files(request.clone(), &|| false, &|_| {}).unwrap();
    assert!(serde_json::to_vec(&result).unwrap().len() < 2000);
    let manifest: Value =
        serde_json::from_reader(File::open(result["manifest_path"].as_str().unwrap()).unwrap())
            .unwrap();
    assert_eq!(manifest["artifacts"].as_object().unwrap().len(), 9);
    assert_eq!(manifest["observation_count"], 4);
    assert_eq!(manifest["trade_statistics"]["included_count"], 2);
    let parent = Path::new(result["manifest_path"].as_str().unwrap())
        .parent()
        .unwrap();
    use polars::prelude::*;
    let df = ParquetReader::new(File::open(parent.join("composition_equity.parquet")).unwrap())
        .finish()
        .unwrap();
    assert_eq!(
        df.column("time_ms").unwrap().dtype(),
        &polars::prelude::DataType::Int64
    );
    assert_eq!(
        df.column("equity")
            .unwrap()
            .f64()
            .unwrap()
            .into_no_null_iter()
            .collect::<Vec<_>>(),
        vec![100., 100., 110., 110.]
    );
    assert!(run_composition_files(request, &|| false, &|_| {})
        .unwrap_err()
        .contains("immutable"));
}

#[test]
fn tampered_files_wrong_candidate_missing_roles_and_cross_run_paths_fail_before_publication() {
    for damage in ["hash", "candidate", "missing", "count", "path"] {
        let temp = tempfile::tempdir().unwrap();
        let mut request = request(temp.path());
        let source = &mut request.sources[0];
        match damage {
            "hash" => {
                source
                    .tables
                    .get_mut("execution_equity_curve")
                    .unwrap()
                    .content_hash = "sha256:".to_owned() + &"0".repeat(64)
            }
            "candidate" => source.identity.candidate_id = "wrong:single_backtest:fixed".into(),
            "missing" => {
                source.tables.remove("asset_fill_ledger");
            }
            "count" => {
                source
                    .tables
                    .get_mut("execution_equity_curve")
                    .unwrap()
                    .selected_rows = 3
            }
            "path" => {
                source
                    .tables
                    .get_mut("execution_equity_curve")
                    .unwrap()
                    .relative_path = "../outside.parquet".into()
            }
            _ => unreachable!(),
        }
        assert!(
            run_composition_files(request, &|| false, &|_| {}).is_err(),
            "{damage}"
        );
        assert!(!temp
            .path()
            .join("run_snapshots/combined/managed_artifacts/composition")
            .exists());
    }
}

#[test]
fn missing_market_bar_is_not_filled_as_a_zero_return_or_market_closure() {
    let temp = tempfile::tempdir().unwrap();
    let mut request = request(temp.path());
    let source = &mut request.sources[0];
    let path = temp
        .path()
        .join(&source.tables["execution_rows"].relative_path);
    use polars::prelude::*;
    let df = ParquetReader::new(File::open(&path).unwrap())
        .finish()
        .unwrap();
    let mut df = df
        .filter(&BooleanChunked::from_slice(
            "mask".into(),
            &[true, false, true, true],
        ))
        .unwrap();
    ParquetWriter::new(File::create(&path).unwrap())
        .finish(&mut df)
        .unwrap();
    source
        .tables
        .insert("execution_rows".into(), reference(temp.path(), &path, 3));
    assert!(run_composition_files(request, &|| false, &|_| {})
        .unwrap_err()
        .contains("missing scheduled"));
}

#[test]
fn cancellation_never_publishes_output() {
    let temp = tempfile::tempdir().unwrap();
    let request = request(temp.path());
    assert!(run_composition_files(request, &|| true, &|_| {})
        .unwrap_err()
        .contains("cancelled"));
    assert!(!temp.path().join("run_snapshots/combined").exists());
}

#[test]
fn invalid_controls_fail_before_source_files_are_opened() {
    let temp = tempfile::tempdir().unwrap();
    let mut input = request(temp.path());
    input.config.rebalance_fee_bps = 1; // Initial-only must not charge a second entry fee.
    input.sources[0]
        .tables
        .get_mut("execution_equity_curve")
        .unwrap()
        .relative_path = "absent".into();
    assert!(run_composition_files(input, &|| false, &|_| {})
        .unwrap_err()
        .contains("allocation mode"));
}

#[test]
fn cancellation_during_save_removes_staging_and_never_publishes_manifest() {
    use std::cell::Cell;
    let temp = tempfile::tempdir().unwrap();
    let input = request(temp.path());
    let saving = Cell::new(false);
    let checks = Cell::new(0);
    let result = run_composition_files(
        input,
        &|| {
            if !saving.get() {
                return false;
            }
            checks.set(checks.get() + 1);
            checks.get() > 3
        },
        &|event| {
            if event["step"] == "composition_save" {
                saving.set(true);
            }
        },
    );
    assert!(result.unwrap_err().contains("cancelled"));
    let parent = temp.path().join("run_snapshots/combined/managed_artifacts");
    assert!(!parent.join("composition").exists());
    assert!(std::fs::read_dir(parent).unwrap().all(|e| !e
        .unwrap()
        .file_name()
        .to_string_lossy()
        .contains("stage")));
}

#[test]
fn periodic_rebalance_file_output_reconciles_outer_fee_separately() {
    let temp = tempfile::tempdir().unwrap();
    let mut input = request(temp.path());
    input.config.mode = AllocationMode::Periodic;
    input.config.rebalance_schedule = Some(RebalanceSchedule::EveryObservation);
    input.config.rebalance_fee_bps = 100;
    let result = run_composition_files(input, &|| false, &|_| {}).unwrap();
    let manifest: Value =
        serde_json::from_reader(File::open(result["manifest_path"].as_str().unwrap()).unwrap())
            .unwrap();
    assert!(manifest["total_rebalance_fees"].as_f64().unwrap() > 0.0);
    assert_eq!(manifest["identities"].as_array().unwrap().len(), 2);
    assert!(
        manifest["artifacts"]["composition_transfers"]["row_count"]
            .as_u64()
            .unwrap()
            > 0
    );
}

#[test]
fn saved_source_full_load_and_aligned_composition_proof() {
    let Ok(path) = std::env::var("COMPOSITION_CASH_PROOF_DESCRIPTOR") else { return };
    let root = std::env::var("COMPOSITION_CASH_PROOF_ROOT").unwrap();
    let d: SavedSource = serde_json::from_reader(File::open(path).unwrap()).unwrap();
    let loaded = source::load(&Path::new(&root).canonicalize().unwrap(), &d, &mut io::ReadBudget::default(), &|| false)
        .expect("verified saved cash source must load");
    assert!(!loaded.observations.is_empty());
    let original_trade_count=loaded.closed_asset_trades.as_ref().unwrap().len();
    let original = loaded.observations.clone();
    let config = CompositionConfig { schema_version: crate::composition::CONTRACT.into(), mode: AllocationMode::InitialOnly, rebalance_schedule: None, rebalance_fee_bps: 0, risk_free_rate_annual: 0.04, rolling_window: 3, rolling_pairs: vec![], valuation_mode: ValuationMode::UnconvertedReturnIndex };
    let out = compose(CompositionInput { config, sources: vec![loaded] }, &|| false, &|_,_,_| {})
        .expect("saved cash source must reconcile as a single sleeve");
    let first = original.iter().rfind(|o| o.time_ms <= out.rows[0].time_ms).unwrap().nav;
    for row in &out.rows {
        let o = original.iter().rfind(|o| o.time_ms <= row.time_ms).unwrap();
        assert!(row.time_ms <= o.valid_until_ms);
        assert!((row.equity - 100.0 * o.nav / first).abs() < 1e-7);
        for (actual, expected) in [(row.long_exposure, o.long_exposure), (row.short_exposure, o.short_exposure), (row.cash_weight, o.cash_weight), (row.receivable_weight, o.receivable_weight)] {
            assert!((actual.unwrap()-expected.unwrap()).abs() < 1e-9);
        }
        assert_eq!(row.asset_weights, o.asset_weights);
    }
    println!("CASH_PROOF observations={} closed_cycles={} aligned_rows={} first={} last={} tax_policy={}", original.len(), original_trade_count, out.rows.len(), out.start_time_ms, out.end_time_ms, out.cash_attribution.account_dividend_tax_policy);
}
