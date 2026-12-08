use arrow_array::{ArrayRef, Float64Array, RecordBatch, StringArray};
use lo2cin4bt_core::engine_service::{handle_engine_service_request, EngineServiceRequest};
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs::File;
use std::sync::Arc;
use tempfile::tempdir;

fn execute(operation: &str, payload: Value) -> Value {
    let request: EngineServiceRequest = serde_json::from_value(json!({"protocol_version":"engine_service.v1", "request_id":"metrics-test", "command":"execute", "operation":operation, "payload":payload})).unwrap();
    serde_json::to_value(handle_engine_service_request(request)).unwrap()
}

#[test]
fn metrics_files_match_existing_kernel_and_keep_reply_small() {
    let temp = tempdir().unwrap();
    let portfolio = temp.path().join("portfolio");
    std::fs::create_dir(&portfolio).unwrap();
    let source = portfolio.join("equity.parquet");
    let dates = [
        "2024-01-02",
        "2024-01-03",
        "2024-01-04",
        "2024-01-02",
        "2024-01-03",
        "2024-01-04",
    ];
    let equity = [100., 110., 105., 100., 95., 103.];
    let df = RecordBatch::try_from_iter([
        (
            "Time",
            Arc::new(StringArray::from_iter_values(dates)) as ArrayRef,
        ),
        (
            "Session_label",
            Arc::new(StringArray::from_iter_values(dates)),
        ),
        (
            "Backtest_id",
            Arc::new(StringArray::from_iter_values(
                ["a:single_backtest:fixed"; 3]
                    .into_iter()
                    .chain(["b:single_backtest:fixed"; 3]),
            )),
        ),
        (
            "Equity_value",
            Arc::new(Float64Array::from(equity.to_vec())),
        ),
        (
            "BAH_Equity",
            Arc::new(Float64Array::from(vec![100., 101., 102., 100., 101., 102.])),
        ),
    ])
    .unwrap();
    let metadata = HashMap::from([
        ("source_marker".to_owned(), "retained".to_owned()),
        ("batch_metadata".to_owned(), "internal".to_owned()),
    ]);
    let schema = Arc::new(df.schema_ref().as_ref().clone().with_metadata(metadata));
    let df = df.with_schema(schema).unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(&source).unwrap(), df.schema(), None).unwrap();
    writer.write(&df).unwrap();
    writer.close().unwrap();
    let metrics = json!({"parquet_path":source,"time_unit":252,"risk_free_rate":0.02,"time_contract":{"schema_version":"metrics_time_contract.v1","event_time":"Time","session_label":"Session_label","available_at":"bar_close","timezone":"UTC","calendar":"XNYS","grain":"session","join_key":"session_label","projection":"last_accepted_equity_per_session","periods_per_year":252}});
    let reference = execute("metrics_parquet", metrics.clone());
    assert_eq!(reference["status"], "ok", "{reference}");
    let result = execute(
        "metrics_parquet_files",
        json!({"metrics":metrics,"parquet_filename":"equity_metrics.parquet","metadata_filename":"equity_metadata.json"}),
    );
    assert_eq!(result["status"], "ok", "{result}");
    let artifact = &result["result"];
    assert!(serde_json::to_vec(artifact).unwrap().len() < 4096);
    assert!(artifact.get("enriched_rows").is_none());
    let reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(artifact["parquet_path"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    let metadata = reader.schema().metadata();
    assert_eq!(metadata["source_marker"], "retained");
    assert!(!metadata.contains_key("batch_metadata"));
    let output = reader
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let read_column = |name: &str| -> Vec<Option<f64>> {
        output
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .iter()
            })
            .collect()
    };
    assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 6);
    assert_eq!(read_column("Equity_value"), equity.map(Some));
    let metadata: Value = serde_json::from_slice(
        &std::fs::read(artifact["metadata_path"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    for (index, expected) in reference["result"]["metrics"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
    {
        for (key, value) in expected.as_object().unwrap() {
            assert_eq!(&metadata[index][key], value);
        }
        assert_eq!(
            metadata[index]["Annualization"],
            reference["result"]["annualization"]
        );
    }
    for row in reference["result"]["enriched_rows"].as_array().unwrap() {
        let index = row["row_index"].as_u64().unwrap() as usize;
        for name in ["Drawdown", "BAH_Equity", "BAH_Return", "BAH_Drawdown"] {
            assert_eq!(read_column(name)[index], row[name].as_f64());
        }
    }
    assert_eq!(
        execute(
            "metrics_parquet_files",
            json!({"metrics":metrics,"parquet_filename":"equity_metrics.parquet","metadata_filename":"equity_metadata.json"})
        )["status"],
        "error"
    );
}
