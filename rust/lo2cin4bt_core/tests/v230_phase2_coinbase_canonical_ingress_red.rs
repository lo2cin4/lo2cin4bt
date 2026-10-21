use arrow_array::{RecordBatchReader, TimestampNanosecondArray};
use arrow_schema::{DataType, TimeUnit};
use chrono::{Duration, TimeZone, Utc};
use lo2cin4bt_core::coinbase_market_data_ingress::{
    run_coinbase_market_data_ingress, CoinbaseCancellation, CoinbaseCandleTransport,
    CoinbaseHttpError, CoinbaseHttpResponse, CoinbaseMarketDataIngressInput,
    COINBASE_MAX_LIVE_BYTES,
};
use lo2cin4bt_core::market_data_kernel::MarketDataBundleV3;
use lo2cin4bt_core::{
    materialize_execution_timeline_from_ingress, replay_market_data_bundle_v3,
    seal_market_data_bundle_v3, MarketDataBundleV3ReplayInput, MarketDataBundleV3SealInput,
    MarketDataIngressTimelineInput,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fs::File;
use tempfile::tempdir;

struct FakeTransport {
    responses: VecDeque<Result<CoinbaseHttpResponse, CoinbaseHttpError>>,
}

impl CoinbaseCandleTransport for FakeTransport {
    fn fetch_candles(
        &mut self,
        _product_id: &str,
        _window: &lo2cin4bt_core::coinbase_market_data_ingress::CoinbaseCandleWindow,
        _granularity_seconds: i64,
    ) -> Result<CoinbaseHttpResponse, CoinbaseHttpError> {
        self.responses
            .pop_front()
            .expect("fixture response for every requested page")
    }
}

fn input(
    start: chrono::DateTime<Utc>,
    end: chrono::DateTime<Utc>,
) -> CoinbaseMarketDataIngressInput {
    CoinbaseMarketDataIngressInput {
        product_id: "BTC-USD".to_string(),
        source_identity: "coinbase:BTC-USD:2024-01".to_string(),
        start,
        end,
        granularity_seconds: 60,
        batch_rows: 2,
        max_live_bytes: COINBASE_MAX_LIVE_BYTES,
        max_attempts: 3,
        cancellation: CoinbaseCancellation {
            token_id: "canonical-test".to_string(),
            checkpoint: "between_batches".to_string(),
        },
    }
}

#[test]
fn coinbase_reference_artifact_bounds_row_groups_without_dropping_rows() {
    use lo2cin4bt_core::coinbase_market_data_ingress::run_coinbase_market_data_reference_ingress;
    let start = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap();
    let temp = tempdir().unwrap();
    let output = temp.path().join("bounded-reference.parquet");
    let body = format!("[{}]", (0..5).map(|i| format!("[{},1,3,2,2.5,1]", (start + Duration::minutes(i)).timestamp())).collect::<Vec<_>>().join(","));
    let mut transport = FakeTransport { responses: VecDeque::from([Ok(CoinbaseHttpResponse { status: 200, body, retry_after_seconds: None })]) };
    let result = run_coinbase_market_data_reference_ingress(
        input(start, start + Duration::minutes(5)), "benchmark".into(),
        &mut transport, |_| false, &output,
    ).unwrap();
    assert!(result.atomic_publish);
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(output).unwrap()).unwrap();
    assert_eq!(builder.metadata().file_metadata().num_rows(), 5);
    assert!(builder.metadata().row_groups().iter().all(|group| group.num_rows() <= 2));
    assert_eq!(builder.build().unwrap().map(|batch| batch.unwrap().num_rows()).sum::<usize>(), 5);
}

#[test]
fn coinbase_output_uses_shared_execution_schema_and_preserves_fractional_volume() {
    let start = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap();
    let temp = tempdir().unwrap();
    let output = temp.path().join("coinbase.parquet");
    let body = format!(
        "[[{},1,3,2,2.5,0.125],[{},1,3,2,2.5,1.5]]",
        start.timestamp(),
        (start + Duration::minutes(1)).timestamp()
    );
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(CoinbaseHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })]),
    };

    let result = run_coinbase_market_data_ingress(
        input(start, start + Duration::minutes(2)),
        &mut transport,
        |_| false,
        &output,
    )
    .expect("canonical Coinbase ingress should seal a shared artifact");

    assert_eq!(result.connector_id, "coinbase_rust_v1");
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&output).unwrap())
        .unwrap()
        .with_batch_size(8192)
        .build()
        .unwrap();
    let schema = reader.schema();
    let fields = schema.fields();
    assert_eq!(fields.len(), 11);
    assert_eq!(
        fields
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        vec![
            "source_row_id",
            "execution_stream_id",
            "symbol",
            "session_label",
            "event_timestamp",
            "available_timestamp",
            "open",
            "high",
            "low",
            "close",
            "volume",
        ]
    );
    assert_eq!(
        fields[4].data_type(),
        &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
    );
    assert_eq!(
        fields[5].data_type(),
        &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
    );
    assert_eq!(fields[10].data_type(), &DataType::Float64);
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(batches.len(), 1);
    let event_time = batches[0]
        .column(4)
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .unwrap();
    assert_eq!(
        event_time.value(0),
        (start + Duration::minutes(1))
            .timestamp_nanos_opt()
            .unwrap()
    );
    assert_eq!(
        event_time.value(1),
        (start + Duration::minutes(2))
            .timestamp_nanos_opt()
            .unwrap()
    );
    let volume = batches[0]
        .column(10)
        .as_any()
        .downcast_ref::<arrow_array::Float64Array>()
        .unwrap();
    assert_eq!(volume.value(0), 0.125);
    assert_eq!(volume.value(1), 1.5);
}

#[test]
fn coinbase_between_batches_cancellation_publishes_nothing() {
    let start = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap();
    let temp = tempdir().unwrap();
    let output = temp.path().join("coinbase.parquet");
    let body = format!(
        "[[{},1,3,2,2.5,0.125],[{},1,3,2,2.5,1.5]]",
        start.timestamp(),
        (start + Duration::minutes(1)).timestamp()
    );
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(CoinbaseHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })]),
    };
    let error = run_coinbase_market_data_ingress(
        input(start, start + Duration::minutes(2)),
        &mut transport,
        |_| true,
        &output,
    )
    .expect_err("cancellation must fail closed");
    assert_eq!(error.to_string(), "coinbase canceled at between_batches");
    assert!(!output.exists());
    assert_eq!(
        std::fs::read_dir(temp.path()).unwrap().count(),
        0,
        "scratch directory must be cleaned after cancellation"
    );
}

#[test]
fn coinbase_artifact_replays_through_shared_execution_timeline_validator() {
    let start = Utc.with_ymd_and_hms(2024, 3, 8, 14, 30, 0).unwrap();
    let temp = tempdir().unwrap();
    let output = temp.path().join("coinbase.parquet");
    let body = format!(
        "[[{},1,3,2,2.5,0.125],[{},1,3,2,2.5,1.5]]",
        start.timestamp(),
        (start + Duration::minutes(1)).timestamp()
    );
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(CoinbaseHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })]),
    };
    let result = run_coinbase_market_data_ingress(
        input(start, start + Duration::minutes(2)),
        &mut transport,
        |_| false,
        &output,
    )
    .unwrap();
    let artifact_hash = format!(
        "{:x}",
        Sha256::digest(std::fs::read(&output).expect("sealed artifact must be readable"))
    );
    let authority = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../../tests/fixtures/v230/cross-market-replay-v1/tables/session_windows_xnys.parquet",
    );
    let timeline_input = MarketDataIngressTimelineInput {
        schema_version: "market_data_ingress_timeline_request.v1".to_string(),
        connector_id: "coinbase_rust_v1".to_string(),
        ingress_path: output.to_string_lossy().into_owned(),
        ingress_artifact_hash: artifact_hash,
        source_hash: result.source_hash,
        execution_stream: json!({
            "stream_id": "coinbase_60s",
            "role": "execution",
            "row_key_kind": "event_timestamp",
            "bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "minute",
                "price_type": "last",
                "partial_final_bar_policy": "omit"
            },
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "availability_policy": "bar_close"
            }
        }),
        session_model: json!({
            "calendar_id": "XNYS",
            "timezone": "America/New_York",
            "session_scope": "regular"
        }),
        session_window_authority: lo2cin4bt_core::market_data_kernel::SessionWindowAuthorityInput {
            calendar_id: "XNYS".to_string(),
            rules_version: "fixture-2024-v1".to_string(),
            logical_rows_hash: "5f70b9e6178b55ed9303217a06abbf21f3145834e57eb1990a180238391ab0d4"
                .to_string(),
            table_path: authority.to_string_lossy().into_owned(),
        },
        batch_rows: 2,
    };
    let replay = materialize_execution_timeline_from_ingress(timeline_input).unwrap();
    assert_eq!(replay.row_count, 2);
    assert_eq!(
        replay.schema_version,
        "market_data_ingress_timeline_result.v1"
    );
}

#[test]
fn coinbase_artifact_can_be_sealed_and_replayed_as_market_data_bundle_v3() {
    let start = Utc.with_ymd_and_hms(2024, 3, 8, 14, 31, 0).unwrap();
    let temp = tempdir().unwrap();
    let output = temp.path().join("coinbase.parquet");
    let body = format!(
        "[[{},1,3,2,2.5,0.125],[{},1,3,2,2.5,1.5]]",
        start.timestamp(),
        (start + Duration::minutes(1)).timestamp()
    );
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(CoinbaseHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })]),
    };
    run_coinbase_market_data_ingress(
        {
            let mut value = input(start, start + Duration::minutes(2));
            value.product_id = "SNDK".to_string();
            value.source_identity = "coinbase_60s".to_string();
            value
        },
        &mut transport,
        |_| false,
        &output,
    )
    .unwrap();

    let ingress_root = temp.path().join("ingress");
    let tables = ingress_root.join("tables");
    std::fs::create_dir_all(&tables).unwrap();
    std::fs::copy(&output, tables.join("execution_rows.parquet")).unwrap();
    let fixture_tables = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/v230/cross-market-replay-v1/tables");
    for name in [
        "reference_market_direction.parquet",
        "session_windows_xkrx.parquet",
        "session_windows_xnys.parquet",
        "eligibility_mapping.parquet",
    ] {
        std::fs::copy(fixture_tables.join(name), tables.join(name)).unwrap();
    }
    let bundle_output = temp.path().join("bundles");
    std::fs::create_dir_all(&bundle_output).unwrap();
    let mut value: serde_json::Value = serde_json::from_str(include_str!(
        "../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
    ))
    .unwrap();
    value["execution_stream"]["stream_id"] = json!("coinbase_60s");
    value["execution_stream"]["symbols"] = json!(["SNDK"]);
    value["execution_stream"]["provider_id"] = json!("coinbase");
    value["execution_stream"]["connector_id"] = json!("coinbase_rust_v1");
    value["reference_streams"][0]["feature_identity"]["alignment"]
        ["destination_execution_stream_id"] = json!("coinbase_60s");
    value["execution_stream"]["bar_spec"] = json!({
        "aggregation": "time",
        "step": 1,
        "unit": "minute",
        "price_type": "last",
        "partial_final_bar_policy": "omit"
    });
    value["tables"]["execution_rows"]["row_count"] = json!(2);
    value["lineage"]["execution"]["connector_id"] = json!("coinbase_rust_v1");
    value["lineage"]["execution"]["availability_model"] = json!("bar_close");
    let draft: MarketDataBundleV3 = serde_json::from_value(value).unwrap();
    let sealed = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: draft,
        ingress_root: ingress_root.to_string_lossy().into_owned(),
        output_root: bundle_output.to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("Coinbase shared artifact must pass the v3 seal path");
    assert_eq!(sealed.status, "pass");
    let bundle_root = std::path::Path::new(&sealed.bundle_root);
    let manifest: MarketDataBundleV3 =
        serde_json::from_slice(&std::fs::read(bundle_root.join("manifest.json")).unwrap()).unwrap();
    let replay = replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
        manifest,
        bundle_root: sealed.bundle_root,
        batch_rows: 2,
    })
    .unwrap();
    assert_eq!(replay.status, "pass");
    assert_eq!(
        replay
            .tables
            .iter()
            .find(|table| table.table_id == "execution_rows")
            .unwrap()
            .row_count,
        2
    );
}
