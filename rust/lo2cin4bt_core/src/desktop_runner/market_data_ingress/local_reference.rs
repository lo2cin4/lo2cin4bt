//! Explicit-time reference CSVs are data inputs. Keep absolute host paths out of the seal.
use super::*;

pub(in crate::desktop_runner) fn dataset_path(s: &str) -> Result<&Path, String> {
    let path = Path::new(s);
    if !path.starts_with("workspace/datasets")
        || path.extension().and_then(|e| e.to_str()) != Some("csv")
        || s.contains(':')
        || !path
            .components()
            .all(|p| matches!(p, std::path::Component::Normal(_)))
    {
        return Err("Expected a CSV below workspace/datasets".into());
    }
    Ok(path)
}

pub(super) fn ingest(
    root: &Path,
    reference: &ReferenceStream,
    output: &Path,
    window: &YahooChartWindow,
    canceled: &dyn Fn() -> bool,
) -> Result<usize, String> {
    let ReferenceSource::LocalFile {
        path,
        event_time_column,
        available_time_column,
    } = &reference.source
    else {
        return Err("Expected CSV source".into());
    };
    if reference.connector_id != "csv_rust_v1"
        || reference.calendar_id != "XNYS"
        || reference.bar_spec.unit != "day"
        || reference.bar_spec.step != 1
        || reference.availability_identity.lag() != "PT0S"
    {
        return Err("Explicit reference CSV requires daily XNYS data without an extra lag".into());
    }
    let source = super::super::selected_replay::fenced(root, dataset_path(path)?)?;
    check_cancel(canceled)?;
    let input:CsvMarketDataIngressInput=serde_json::from_value(json!({
        "schema_version":"csv_market_data_ingress_request.v1","connector_id":"csv_rust_v1",
        "stream_role":"reference","mode":"reference_table",
        "source_identity":{"source_id":reference.feature_id,"provider_id":"csv","connector_id":"csv_rust_v1"},
        "source_path":source,"reference":{"feature_id":reference.feature_id,
            "source_calendar_id":reference.calendar_id,"timezone":reference.timezone,
            "columns":{"event_timestamp":event_time_column,"available_timestamp":available_time_column,
                "symbol":"__feature_id__","source_row_id":"__row_ordinal__",
                "source_session_label":"__event_date__","value":reference.feature_identity.field},
            "availability_identity":reference.availability_identity},
        "window":{"boundary":"left_closed_right_open","start":window.start.to_rfc3339(),
            "end_exclusive":window.end_exclusive.to_rfc3339()},
        "ingress_path":output,"batch_rows":8192,"max_decoded_batch_bytes":67108864,
        "cancellation":{"token_id":reference.feature_id,"checkpoint":"between_batches"}
    })).map_err(err)?;
    let columns = serde_json::to_value(
        &input
            .reference
            .as_ref()
            .ok_or("Missing reference spec")?
            .columns,
    )
    .map_err(err)?;
    let result = run_csv_market_data_ingress_with_checkpoint(input, |_| canceled()).map_err(err)?;
    check_cancel(canceled)?;
    let proof = crate::market_data_kernel::ReferenceIngressValidationInput {
        schema_version: "reference_ingress_validation_request.v1".into(),
        connector_id: reference.connector_id.clone(),
        expected_connector_id: "csv_rust_v1".into(),
        expected_provider_id: "csv".into(),
        expected_result_schema_version: "csv_market_data_ingress_result.v1".into(),
        expected_stream_role: "reference".into(),
        expected_feature_id: reference.feature_id.clone(),
        expected_source_path: source
            .to_str()
            .ok_or("Invalid reference path encoding")?
            .into(),
        expected_source_calendar_id: reference.calendar_id.clone(),
        expected_timezone: reference.timezone.clone(),
        expected_columns: columns,
        expected_availability_identity: serde_json::to_value(&reference.availability_identity)
            .map_err(err)?,
        result: serde_json::to_value(&result).map_err(err)?,
        batch_rows: 8192,
    };
    let verified = crate::market_data_kernel::validate_reference_ingress_artifact(proof)?;
    check_cancel(canceled)?;
    if result.row_count == 0 {
        return Err("Empty CSV reference window".into());
    }
    Ok(verified.row_count)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn dataset_fence() {
        assert!(dataset_path("workspace/datasets/index.csv").is_ok());
        for p in [
            "workspace/datasets/../other.csv",
            "C:/work/index.csv",
            "workspace/datasets/x:stream.csv",
            "../workspace/datasets/x.csv",
            "workspace/datasets/file.exe",
        ] {
            assert!(dataset_path(p).is_err());
        }
    }
    #[test]
    #[ignore = "requires a local CSV dataset and a matching sealed reference manifest"]
    fn csv_reference_roundtrip() {
        let manifest: MarketDataBundleV3 = serde_json::from_slice(
            &fs::read(std::env::var_os("LO2CIN4BT_REPLAY_TEST_MANIFEST").unwrap()).unwrap(),
        )
        .unwrap();
        let config: Value = serde_json::from_slice(
            &fs::read(std::env::var_os("LO2CIN4BT_CONFIG").unwrap()).unwrap(),
        )
        .unwrap();
        let root = PathBuf::from(std::env::var_os("LO2CIN4BT_DATASET_ROOT").unwrap());
        let temp = tempfile::tempdir().unwrap();
        let submission:crate::desktop_runner::backtest::Submission=serde_json::from_value(json!({
            "repo_root":root,"config_path":std::env::var_os("LO2CIN4BT_CONFIG").unwrap().to_str().unwrap(),
            "admission":crate::desktop_runner::test_admission(&root,&config,None),"config_filename":"strategy_run.json","run_id":"test_ref","server_session_id":"test",
            "owner_pid":std::process::id(),"content":config.to_string()
        })).unwrap();
        let compiled = crate::desktop_runner::backtest::admit_strategy(config, None, crate::strategy_compiler::AdmissionIntent::NewRun).unwrap();
        let plan = crate::desktop_runner::backtest::ingress::plan(
            &submission,
            &compiled["engine_request"],
        )
        .unwrap()
        .materialize(temp.path())
        .unwrap();
        assert_eq!(
            plan["draft_manifest"]["mapping_derivation_policy"],
            json!(manifest.mapping_derivation_policy)
        );
        assert_eq!(
            plan["draft_manifest"]["lineage"]["source_units"]["eligibility_mapping"][0]["unit_id"],
            plan["draft_manifest"]["mapping_derivation_policy"]["policy_id"]
        );
        let planned: IngressPlan = serde_json::from_value(plan).unwrap();
        assert_eq!(planned.dataset_root.as_ref(), Some(&root));
        assert_eq!(
            planned.draft_manifest.reference_streams.len(),
            manifest.reference_streams.len()
        );
        let bounds =
            crate::desktop_runner::backtest::ingress::provider_window(&compiled["engine_request"])
                .unwrap();
        let window = YahooChartWindow {
            start: bounds.fetch_start,
            end_exclusive: bounds.end,
        };
        let mut count = 0;
        for reference in &planned.draft_manifest.reference_streams {
            if !matches!(reference.source, ReferenceSource::LocalFile { .. }) {
                continue;
            }
            let dest = temp.path().join(format!("ref{count}.parquet"));
            let rows = ingest(&root, reference, &dest, &window, &|| false).unwrap();
            assert_eq!(
                rows,
                manifest.tables.reference_rows[&reference.feature_id].row_count
            );
            eprintln!("{} rows={rows}", reference.feature_id);
            let old = PathBuf::from(std::env::var_os("LO2CIN4BT_REPLAY_TEST_MANIFEST").unwrap());
            let table = &manifest.tables.reference_rows[&reference.feature_id];
            let original = super::super::super::selected_replay::fenced(
                old.parent().unwrap(),
                Path::new(&table.path),
            )
            .unwrap();
            let read = |path: &Path| {
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                    File::open(path).unwrap(),
                )
                .unwrap()
                .with_batch_size(8192)
                .build()
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>()
            };
            let left = read(&original);
            let right = read(&dest);
            assert_eq!(left.len(), right.len());
            for (a, b) in left.iter().zip(&right) {
                assert_eq!(a.num_columns(), b.num_columns());
                for field in a.schema().fields() {
                    let name = field.name();
                    assert!(
                        a.column_by_name(name).unwrap().to_data()
                            == b.column_by_name(name).unwrap().to_data(),
                        "reference mismatch at {name}"
                    );
                }
            }
            count += 1;
        }
        assert!(count > 0);
    }
}
