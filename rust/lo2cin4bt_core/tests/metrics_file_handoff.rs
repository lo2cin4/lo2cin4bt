use lo2cin4bt_core::engine_service::{handle_engine_service_request, EngineServiceRequest};
use polars::prelude::*;
use serde_json::{json, Value};
use std::fs::File;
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
    let mut df = df!("Time"=>["2024-01-02","2024-01-03","2024-01-04","2024-01-02","2024-01-03","2024-01-04"], "Session_label"=>["2024-01-02","2024-01-03","2024-01-04","2024-01-02","2024-01-03","2024-01-04"], "Backtest_id"=>["a:single_backtest:fixed","a:single_backtest:fixed","a:single_backtest:fixed","b:single_backtest:fixed","b:single_backtest:fixed","b:single_backtest:fixed"], "Equity_value"=>[100.,110.,105.,100.,95.,103.], "BAH_Equity"=>[100.,101.,102.,100.,101.,102.]).unwrap();
    ParquetWriter::new(File::create(&source).unwrap()).finish(&mut df).unwrap();
    let metrics = json!({"parquet_path":source,"time_unit":252,"risk_free_rate":0.02,"time_contract":{"schema_version":"metrics_time_contract.v1","event_time":"Time","session_label":"Session_label","available_at":"bar_close","timezone":"UTC","calendar":"XNYS","grain":"session","join_key":"session_label","projection":"last_accepted_equity_per_session","periods_per_year":252}});
    let reference = execute("metrics_parquet", metrics.clone());
    assert_eq!(reference["status"], "ok", "{reference}");
    let result = execute("metrics_parquet_files", json!({"metrics":metrics,"parquet_filename":"equity_metrics.parquet","metadata_filename":"equity_metadata.json"}));
    assert_eq!(result["status"], "ok", "{result}");
    let artifact = &result["result"];
    assert!(serde_json::to_vec(artifact).unwrap().len() < 4096);
    assert!(artifact.get("enriched_rows").is_none());
    let output = ParquetReader::new(File::open(artifact["parquet_path"].as_str().unwrap()).unwrap()).finish().unwrap();
    assert_eq!(output.height(), 6);
    assert_eq!(output.column("Equity_value").unwrap(), df.column("Equity_value").unwrap());
    let metadata: Value = serde_json::from_slice(&std::fs::read(artifact["metadata_path"].as_str().unwrap()).unwrap()).unwrap();
    for (index, expected) in reference["result"]["metrics"].as_array().unwrap().iter().enumerate() {
        for (key, value) in expected.as_object().unwrap() { assert_eq!(&metadata[index][key], value); }
        assert_eq!(metadata[index]["Annualization"], reference["result"]["annualization"]);
    }
    for row in reference["result"]["enriched_rows"].as_array().unwrap() {
        let index = row["row_index"].as_u64().unwrap() as usize;
        for name in ["Drawdown", "BAH_Equity", "BAH_Return", "BAH_Drawdown"] {
            assert_eq!(output.column(name).unwrap().f64().unwrap().get(index), row[name].as_f64());
        }
    }
    assert_eq!(execute("metrics_parquet_files", json!({"metrics":metrics,"parquet_filename":"equity_metrics.parquet","metadata_filename":"equity_metadata.json"}))["status"], "error");
}
