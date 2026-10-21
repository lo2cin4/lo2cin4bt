use arrow_array::RecordBatchReader;
use arrow_schema::{DataType, TimeUnit};
use chrono::{Duration, TimeZone, Utc};
use lo2cin4bt_core::binance_market_data_ingress::{
    decode_binance_kline_page, run_binance_market_data_ingress,
    run_binance_market_data_ingress_multi, run_binance_market_data_reference_ingress,
    tee_binance_cash_execution_evidence_v2,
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

struct PerpetualTransport(FakeTransport);
impl BinanceKlineTransport for PerpetualTransport {
    fn market(&self) -> lo2cin4bt_core::binance_market_data_ingress::BinanceMarket {
        lo2cin4bt_core::binance_market_data_ingress::BinanceMarket::UsdtPerpetual
    }
    fn fetch_klines(&mut self, symbol: &str, window: &lo2cin4bt_core::binance_market_data_ingress::BinanceKlineWindow, interval: &str) -> Result<BinanceHttpResponse, BinanceHttpError> {
        self.0.fetch_klines(symbol, window, interval)
    }
}

fn fixture_transport(body: String) -> FakeTransport {
    FakeTransport { responses: VecDeque::from([Ok(BinanceHttpResponse { status: 200, body, retry_after_seconds: None })]), calls: 0 }
}

#[test]
fn perpetual_and_spot_identical_rows_have_distinct_source_hashes_and_metadata() {
    use lo2cin4bt_core::binance_market_data_ingress::BinanceMarket;
    let temp = tempdir().unwrap();
    let body = format!("[{}]", row(start(), "1"));
    let request = input(start(), start() + Duration::minutes(1));
    let spot = run_binance_market_data_ingress(request.clone(), &mut fixture_transport(body.clone()), |_| false, temp.path().join("spot.parquet")).unwrap();
    let mut perpetual = request;
    perpetual.market = BinanceMarket::UsdtPerpetual;
    let target = temp.path().join("perpetual.parquet");
    let perp = run_binance_market_data_ingress(perpetual, &mut PerpetualTransport(fixture_transport(body)), |_| false, &target).unwrap();
    assert_eq!(spot.logical_rows_hash, perp.logical_rows_hash);
    assert_ne!(spot.source_hash, perp.source_hash);
    lo2cin4bt_core::binance_market_data_ingress::validate_market_artifact(&target, BinanceMarket::UsdtPerpetual).unwrap();
    assert!(lo2cin4bt_core::binance_market_data_ingress::validate_market_artifact(&target, BinanceMarket::Spot).unwrap_err().contains("mismatch"));
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(target).unwrap()).unwrap();
    assert_eq!(reader.schema().metadata().get("market_type").map(String::as_str), Some("usdt_perpetual"));
}

#[test]
fn perpetual_missing_middle_or_tail_is_not_fabricated_and_publishes_nothing() {
    use lo2cin4bt_core::binance_market_data_ingress::BinanceMarket;
    for body in [format!("[{}]", row(start(), "1")), format!("[{},{}]", row(start(), "1"), row(start() + Duration::minutes(2), "1"))] {
        let temp = tempdir().unwrap();
        let output = temp.path().join("missing.parquet");
        let mut request = input(start(), start() + Duration::minutes(3));
        request.market = BinanceMarket::UsdtPerpetual;
        let error = run_binance_market_data_ingress(request, &mut PerpetualTransport(fixture_transport(body)), |_| false, &output).unwrap_err();
        assert!(error.to_string().contains("interval is missing"));
        assert!(!output.exists());
    }
}

#[test]
fn perpetual_rejects_wrong_transport_and_unsupported_interval_before_network() {
    use lo2cin4bt_core::binance_market_data_ingress::{BinanceMarket, run_binance_market_data_ingress_with_observer};
    let mut request = input(start(), start() + Duration::minutes(1));
    request.market = BinanceMarket::UsdtPerpetual;
    let mut transport = fixture_transport("[]".into());
    assert!(run_binance_market_data_ingress_with_observer(request.clone(), &mut transport, |_| false, |_| Ok(())).unwrap_err().to_string().contains("transport"));
    assert_eq!(transport.calls, 0);
    request.interval = "1s".into();
    let mut perpetual = PerpetualTransport(transport);
    assert!(run_binance_market_data_ingress_with_observer(request, &mut perpetual, |_| false, |_| Ok(())).unwrap_err().to_string().contains("1s"));
    assert_eq!(perpetual.0.calls, 0);
}

#[test]
fn usd_m_endpoint_is_not_sufficient_proof_of_usdt_perpetual() {
    use lo2cin4bt_core::binance_market_data_ingress::{BinanceMarket, usdt_perpetual_symbols};
    let symbols = usdt_perpetual_symbols(&json!({"symbols": [
        {"symbol":"AAAUSDT", "contractType":"PERPETUAL", "quoteAsset":"USDT", "marginAsset":"USDT"},
        {"symbol":"DELIVERY", "contractType":"CURRENT_QUARTER", "quoteAsset":"USDT", "marginAsset":"USDT"},
        {"symbol":"BBBUSDC", "contractType":"PERPETUAL", "quoteAsset":"USDC", "marginAsset":"USDC"}
    ]})).unwrap();
    assert_eq!(symbols.into_iter().collect::<Vec<_>>(), vec!["AAAUSDT"]);
    assert!(usdt_perpetual_symbols(&json!({"code":-1})).is_err());
    assert_eq!(BinanceMarket::UsdtPerpetual.kline_endpoint(), "https://fapi.binance.com/fapi/v1/klines");
    assert!(serde_json::from_value::<BinanceMarket>(json!("futures")).is_err());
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
        market: Default::default(),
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
        market: Default::default(),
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
fn binance_cash_v2_opt_in_tees_fake_kline_rows_and_hashes_parent_identity() {
    let start = start();
    let temp = tempdir().unwrap();
    let output = temp.path().join("binance.parquet");
    let cash_root = temp.path().join("cash-evidence");
    std::fs::create_dir(&cash_root).unwrap();
    let source_identity = "binance:BTCUSDT:2024-06:1m";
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
    let session_windows = json!([{
        "session_label": "2024-06-01",
        "open_timestamp": "2024-06-01T00:00:00Z",
        "close_timestamp": "2024-06-02T00:00:00Z"
    }]);
    let cash_request = json!({
        "schema_version": "cash_execution_evidence.v2",
        "capability": {
            "schema_version": "loader_connector_ownership_capability.v1",
            "ownership_token": "cash-token-test",
            "allocator_root": cash_root.to_string_lossy(),
            "stream_role": "execution",
            "canonical_source_id": source_identity,
            "cleanup_authority": "exact_allocator_issued_root_only"
        },
        "output_root": cash_root.to_string_lossy(),
        "instrument_terms": [{
            "symbol": "BTCUSDT",
            "instrument_id": "instrument:BTCUSDT",
            "settlement_currency": "USD",
            "corporate_action_status": "none"
        }],
        "cash_quantity_capability": {
            "schema_version": "cash_quantity_execution.v3",
            "base_currency": "USD",
            "price_basis": "raw_tradable",
            "price_scale": 2,
            "price_increment": 1,
            "quantity_scale": 3,
            "quantity_increment": 1,
            "money_scale": 2,
            "money_increment": 1,
            "raw_price_source": {
                "basis": "raw_tradable",
                "corporate_action_policy": "reject_if_unresolved",
                "source_identity": "binance:spot:trades"
            },
            "settlement_currency_source": {"source_identity": "declared:USD"},
            "capacity_policy": {"kind": "prior_completed_bar", "quantity_field": "volume"}
        }
    });
    let descriptor = tee_binance_cash_execution_evidence_v2(
        result.ingress_path.as_deref().unwrap(),
        &cash_request,
        source_identity,
        "binance_rust_v1",
        &session_windows,
        "crypto-calendar-v1",
        "1m",
        &|| false,
    )
    .unwrap();
    assert_eq!(descriptor["evidence_schema_version"], "cash_execution_evidence.v2");
    assert_eq!(descriptor["connector_id"], "binance_rust_v1");
    assert_eq!(descriptor["session_windows"], session_windows);
    let sidecar_path = cash_root.join(descriptor["artifact_relative_path"].as_str().unwrap());
    assert_eq!(
        descriptor["content_hash"],
        format!("{:x}", Sha256::digest(std::fs::read(&sidecar_path).unwrap()))
    );
    let execution_rows = ParquetRecordBatchReaderBuilder::try_new(File::open(result.ingress_path.unwrap()).unwrap())
        .unwrap()
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let cash_rows = ParquetRecordBatchReaderBuilder::try_new(File::open(sidecar_path).unwrap())
        .unwrap()
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(cash_rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 2);
    let parent_ids = execution_rows[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    let cash_ids = cash_rows[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!(cash_ids.value(0), parent_ids.value(0));
    assert_eq!(cash_ids.value(1), parent_ids.value(1));
    let opens = cash_rows[0]
        .column(7)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    let closes = cash_rows[0]
        .column(8)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    let capacity = cash_rows[0]
        .column(14)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!((opens.value(0), closes.value(0), capacity.value(0)), ("10000", "10200", "0"));
    assert_eq!((opens.value(1), closes.value(1), capacity.value(1)), ("10000", "10200", "125"));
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
fn binance_reference_artifact_bounds_row_groups_without_dropping_rows() {
    let temp = tempdir().unwrap();
    let output = temp.path().join("bounded-reference.parquet");
    let body = format!("[{}]", (0..5).map(|i| row(start() + Duration::minutes(i), "1")).collect::<Vec<_>>().join(","));
    let result = run_binance_market_data_reference_ingress(
        input(start(), start() + Duration::minutes(5)), "benchmark".into(),
        &mut fixture_transport(body), |_| false, &output,
    ).unwrap();
    assert!(result.atomic_publish);
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(output).unwrap()).unwrap();
    assert_eq!(builder.metadata().file_metadata().num_rows(), 5);
    assert!(builder.metadata().row_groups().iter().all(|group| group.num_rows() <= 2));
    assert_eq!(builder.build().unwrap().map(|batch| batch.unwrap().num_rows()).sum::<usize>(), 5);
}

#[test]
fn binance_reference_rejects_zero_batch_before_network_or_publication() {
    let temp = tempdir().unwrap();
    let output = temp.path().join("invalid.parquet");
    let mut request = input(start(), start() + Duration::minutes(1));
    request.batch_rows = 0;
    let mut transport = fixture_transport("[]".into());
    assert!(run_binance_market_data_reference_ingress(request, "benchmark".into(), &mut transport, |_| false, &output).is_err());
    assert_eq!(transport.calls, 0);
    assert!(!output.exists());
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
