use arrow_array::RecordBatchReader;
use arrow_schema::{DataType, TimeUnit};
use chrono::{Duration, TimeZone, Utc};
use lo2cin4bt_core::binance_market_data_ingress::{
    decode_binance_kline_page, run_binance_market_data_ingress,
    run_binance_market_data_ingress_multi, run_binance_market_data_reference_ingress,
    BinanceCancellation, BinanceHttpError, BinanceHttpResponse, BinanceKlineTransport,
    BinanceMarketDataIngressInput, BinanceMultiMarketDataIngressInput, BINANCE_MAX_LIVE_BYTES,
};
use lo2cin4bt_core::{materialize_execution_timeline_from_ingress, MarketDataIngressTimelineInput};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fs::File;
use tempfile::tempdir;

struct FakeTransport {
    responses: VecDeque<Result<BinanceHttpResponse, BinanceHttpError>>,
    calls: usize,
}

impl BinanceKlineTransport for FakeTransport {
    fn fetch_klines(
        &mut self,
        _symbol: &str,
        _window: &lo2cin4bt_core::binance_market_data_ingress::BinanceKlineWindow,
        _interval: &str,
    ) -> Result<BinanceHttpResponse, BinanceHttpError> {
        self.calls += 1;
        self.responses
            .pop_front()
            .expect("fixture response for every requested page")
    }
}

fn start() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2024, 6, 1, 0, 0, 0).unwrap()
}

fn row(timestamp: chrono::DateTime<Utc>, volume: &str) -> String {
    let open_ms = timestamp.timestamp_millis();
    let close_ms = open_ms + 59_999;
    format!(
        "[{open_ms},\"100\",\"103\",\"99\",\"102\",\"{volume}\",{close_ms},\"204\",10,\"1\",\"2\",\"0\"]"
    )
}

#[test]
fn binance_historical_in_range_close_time_is_canonicalized() {
    let start = start();
    let open_ms = start.timestamp_millis();
    let body = serde_json::json!([[
        open_ms,
        "100",
        "103",
        "99",
        "102",
        "1.5",
        open_ms + 32_286,
        "204",
        10,
        "1",
        "2",
        "0"
    ]])
    .to_string();
    let rows = decode_binance_kline_page(&body, start, start + Duration::minutes(1), 60).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].close_time, start + Duration::minutes(1));
}

fn input(
    start: chrono::DateTime<Utc>,
    end: chrono::DateTime<Utc>,
) -> BinanceMarketDataIngressInput {
    BinanceMarketDataIngressInput {
        symbol: "BTCUSDT".to_string(),
        source_identity: "binance:BTCUSDT:2024-06:1m".to_string(),
        start,
        end,
        interval: "1m".to_string(),
        batch_rows: 2,
        max_live_bytes: BINANCE_MAX_LIVE_BYTES,
        max_attempts: 3,
        cancellation: BinanceCancellation {
            token_id: "binance-test-cancel".to_string(),
            checkpoint: "between_batches".to_string(),
        },
    }
}

fn multi_input(
    start: chrono::DateTime<Utc>,
    end: chrono::DateTime<Utc>,
) -> BinanceMultiMarketDataIngressInput {
    BinanceMultiMarketDataIngressInput {
        symbols: vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()],
        source_identity: "binance:BTCUSDT,ETHUSDT:2024-06:1m".to_string(),
        start,
        end,
        interval: "1m".to_string(),
        batch_rows: 2,
        max_live_bytes: BINANCE_MAX_LIVE_BYTES,
        max_attempts: 3,
        cancellation: BinanceCancellation {
            token_id: "binance-multi-test-cancel".to_string(),
            checkpoint: "between_batches".to_string(),
        },
    }
}

#[test]
fn binance_one_minute_artifact_uses_shared_schema_and_preserves_fractional_volume() {
    let start = start();
    let temp = tempdir().unwrap();
    let output = temp.path().join("binance.parquet");
    let body = format!(
        "[{},{}]",
        row(start, "0.125"),
        row(start + Duration::minutes(1), "1.5")
    );
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(BinanceHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })]),
        calls: 0,
    };

    let result = run_binance_market_data_ingress(
        input(start, start + Duration::minutes(2)),
        &mut transport,
        |_| false,
        &output,
    )
    .unwrap();

    assert_eq!(result.connector_id, "binance_rust_v1");
    assert_eq!(result.provider_id, "binance");
    assert!(result.atomic_publish);
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(output).unwrap())
        .unwrap()
        .with_batch_size(8192)
        .build()
        .unwrap();
    let schema = reader.schema();
    let fields = schema.fields();
    assert_eq!(fields.len(), 11);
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
    let volumes = batches[0]
        .column(10)
        .as_any()
        .downcast_ref::<arrow_array::Float64Array>()
        .unwrap();
    assert_eq!(volumes.value(0), 0.125);
    assert_eq!(volumes.value(1), 1.5);
}

#[test]
fn binance_reference_artifact_uses_exact_scalar_schema_and_identity() {
    let start = start();
    let temp = tempdir().unwrap();
    let output = temp.path().join("binance-reference.parquet");
    let body = format!(
        "[{},{}]",
        row(start, "0.125"),
        row(start + Duration::minutes(1), "1.5")
    );
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(BinanceHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })]),
        calls: 0,
    };

    let result = run_binance_market_data_reference_ingress(
        input(start, start + Duration::minutes(2)),
        "benchmark_btcusdt_same_symbol".to_string(),
        &mut transport,
        |_| false,
        &output,
    )
    .unwrap();

    assert_eq!(
        result.validation_state,
        "rust_validated_and_sealed_reference"
    );
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(output).unwrap())
        .unwrap()
        .build()
        .unwrap();
    let schema = reader.schema();
    let fields = schema.fields();
    assert_eq!(
        fields.iter().map(|field| field.name()).collect::<Vec<_>>(),
        vec![
            "feature_id",
            "symbol",
            "value",
            "event_timestamp",
            "available_timestamp",
            "source_session_label",
            "source_row_id",
        ]
    );
    assert_eq!(fields.len(), 7);
    assert_eq!(fields[0].data_type(), &DataType::Utf8);
    assert_eq!(fields[1].data_type(), &DataType::Utf8);
    assert_eq!(fields[2].data_type(), &DataType::Float64);
    assert_eq!(
        fields[3].data_type(),
        &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
    );
    assert_eq!(
        fields[4].data_type(),
        &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
    );
    assert_eq!(fields[5].data_type(), &DataType::Utf8);
    assert_eq!(fields[6].data_type(), &DataType::Utf8);
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    let feature_ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    let symbols = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!(feature_ids.value(0), "benchmark_btcusdt_same_symbol");
    assert_eq!(symbols.value(0), "BTCUSDT");
}

#[test]
fn binance_no_trade_interval_is_explicit_zero_volume_carry() {
    let start = start();
    let body = format!(
        "[{},{}]",
        row(start, "1"),
        row(start + Duration::minutes(2), "2")
    );
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(BinanceHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })]),
        calls: 0,
    };
    let mut captured = Vec::new();
    let result =
        lo2cin4bt_core::binance_market_data_ingress::run_binance_market_data_ingress_with_observer(
            input(start, start + Duration::minutes(3)),
            &mut transport,
            |_| false,
            |rows| {
                captured.extend(rows);
                Ok(())
            },
        )
        .unwrap();

    assert_eq!(result.rows_completed, 3);
    assert_eq!(captured.len(), 3);
    assert_eq!(captured[1].open_time, start + Duration::minutes(1));
    assert_eq!(captured[1].open, captured[0].close);
    assert_eq!(captured[1].high, captured[0].close);
    assert_eq!(captured[1].low, captured[0].close);
    assert_eq!(captured[1].close, captured[0].close);
    assert_eq!(captured[1].volume, 0.0);
}

#[test]
fn binance_between_batches_cancellation_publishes_nothing() {
    let start = start();
    let temp = tempdir().unwrap();
    let output = temp.path().join("binance.parquet");
    let body = format!(
        "[{},{}]",
        row(start, "1"),
        row(start + Duration::minutes(1), "1")
    );
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(BinanceHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })]),
        calls: 0,
    };
    let error = run_binance_market_data_ingress(
        input(start, start + Duration::minutes(2)),
        &mut transport,
        |_| true,
        &output,
    )
    .expect_err("cancellation must fail closed");
    assert_eq!(error.to_string(), "binance canceled at between_batches");
    assert!(!output.exists());
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
}

#[test]
fn binance_multi_symbol_route_seals_one_shared_artifact_without_python_merge() {
    let start = start();
    let temp = tempdir().unwrap();
    let output = temp.path().join("binance-multi.parquet");
    let body = format!(
        "[{},{}]",
        row(start, "0.125"),
        row(start + Duration::minutes(1), "1.5")
    );
    let mut transport = FakeTransport {
        responses: VecDeque::from([
            Ok(BinanceHttpResponse {
                status: 200,
                body: body.clone(),
                retry_after_seconds: None,
            }),
            Ok(BinanceHttpResponse {
                status: 200,
                body,
                retry_after_seconds: None,
            }),
        ]),
        calls: 0,
    };

    let result = run_binance_market_data_ingress_multi(
        multi_input(start, start + Duration::minutes(2)),
        &mut transport,
        |_| false,
        &output,
    )
    .unwrap();

    assert_eq!(result.rows_completed, 4);
    assert_eq!(result.symbols, vec!["BTCUSDT", "ETHUSDT"]);
    assert!(result.atomic_publish);
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(output).unwrap())
        .unwrap()
        .build()
        .unwrap();
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    let symbols = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(2)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap()
                .iter()
                .map(|value| value.unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(symbols, vec!["BTCUSDT", "BTCUSDT", "ETHUSDT", "ETHUSDT"]);
}

#[test]
fn binance_rate_limit_retries_the_same_page_without_fallback() {
    let start = start();
    let body = format!(
        "[{},{}]",
        row(start, "1"),
        row(start + Duration::minutes(1), "1")
    );
    let mut transport = FakeTransport {
        responses: VecDeque::from([
            Ok(BinanceHttpResponse {
                status: 429,
                body: "{}".to_string(),
                retry_after_seconds: Some(0),
            }),
            Ok(BinanceHttpResponse {
                status: 200,
                body,
                retry_after_seconds: None,
            }),
        ]),
        calls: 0,
    };
    let result =
        lo2cin4bt_core::binance_market_data_ingress::run_binance_market_data_ingress_with_observer(
            input(start, start + Duration::minutes(2)),
            &mut transport,
            |_| false,
            |_| Ok(()),
        )
        .unwrap();
    assert_eq!(transport.calls, 2);
    assert_eq!(result.attempts_total, 2);
    assert_eq!(result.rows_completed, 2);
}

#[test]
fn binance_request_identity_changes_source_hash() {
    let start = start();
    let body = format!(
        "[{},{}]",
        row(start, "1"),
        row(start + Duration::minutes(1), "1")
    );
    let mut first = FakeTransport {
        responses: VecDeque::from([Ok(BinanceHttpResponse {
            status: 200,
            body: body.clone(),
            retry_after_seconds: None,
        })]),
        calls: 0,
    };
    let mut second = FakeTransport {
        responses: VecDeque::from([Ok(BinanceHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })]),
        calls: 0,
    };
    let first_input = input(start, start + Duration::minutes(2));
    let mut second_input = first_input.clone();
    second_input.source_identity.push_str(":other");
    let first_result =
        lo2cin4bt_core::binance_market_data_ingress::run_binance_market_data_ingress_with_observer(
            first_input,
            &mut first,
            |_| false,
            |_| Ok(()),
        )
        .unwrap();
    let second_result =
        lo2cin4bt_core::binance_market_data_ingress::run_binance_market_data_ingress_with_observer(
            second_input,
            &mut second,
            |_| false,
            |_| Ok(()),
        )
        .unwrap();
    assert_ne!(first_result.source_hash, second_result.source_hash);
}

#[test]
fn binance_artifact_replays_through_shared_execution_validator() {
    let start = Utc.with_ymd_and_hms(2024, 3, 8, 14, 31, 0).unwrap();
    let temp = tempdir().unwrap();
    let output = temp.path().join("binance.parquet");
    let body = format!(
        "[{},{}]",
        row(start, "0.125"),
        row(start + Duration::minutes(1), "1.5")
    );
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(BinanceHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })]),
        calls: 0,
    };
    let result = run_binance_market_data_ingress(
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
    let replay = materialize_execution_timeline_from_ingress(MarketDataIngressTimelineInput {
        schema_version: "market_data_ingress_timeline_request.v1".to_string(),
        connector_id: "binance_rust_v1".to_string(),
        ingress_path: output.to_string_lossy().into_owned(),
        ingress_artifact_hash: artifact_hash,
        source_hash: result.source_hash,
        execution_stream: json!({
            "stream_id": "binance_1m",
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
    })
    .unwrap();
    assert_eq!(replay.row_count, 2);
    assert_eq!(
        replay.schema_version,
        "market_data_ingress_timeline_result.v1"
    );
}
