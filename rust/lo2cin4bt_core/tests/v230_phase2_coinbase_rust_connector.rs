use chrono::{Duration, TimeZone, Utc};
use lo2cin4bt_core::coinbase_market_data_ingress::{
    decode_coinbase_candle_page, plan_coinbase_candle_windows, raise_for_status,
    run_coinbase_market_data_ingress, run_coinbase_market_data_ingress_multi,
    run_coinbase_market_data_ingress_with_observer, CoinbaseCancellation, CoinbaseCandle,
    CoinbaseCandleError, CoinbaseCandleTransport, CoinbaseHttpError, CoinbaseHttpResponse,
    CoinbaseIngressError, CoinbaseIngressProgress, CoinbaseMarketDataIngressInput,
    CoinbaseMultiMarketDataIngressInput, COINBASE_INGRESS_CONTRACT, COINBASE_MAX_LIVE_BYTES,
    COINBASE_USER_AGENT,
};
use std::collections::VecDeque;
use tempfile::tempdir;

fn start() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap()
}

#[test]
fn coinbase_planner_uses_fixed_300_bar_half_open_windows() {
    let windows =
        plan_coinbase_candle_windows(start(), start() + Duration::seconds(601 * 60), 60).unwrap();
    assert_eq!(windows.len(), 3);
    assert_eq!(windows[0].end - windows[0].start, Duration::minutes(300));
    assert_eq!(windows[1].start, windows[0].end);
    assert_eq!(windows[2].end - windows[2].start, Duration::minutes(1));
}

#[test]
fn coinbase_decoder_filters_boundary_and_normalizes_descending_page() {
    let page_start = start();
    let page_end = start() + Duration::minutes(2);
    let body = format!(
        "[[{},1,3,2,2.5,10],[{},1,3,2,2.5,10],[{},1,3,2,2.5,10]]",
        (start() + Duration::minutes(1)).timestamp(),
        start().timestamp(),
        (start() - Duration::minutes(1)).timestamp(),
    );
    let rows = decode_coinbase_candle_page(&body, page_start, page_end, 60).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].timestamp, page_start);
    assert_eq!(rows[1].timestamp, page_start + Duration::minutes(1));
}

#[test]
fn coinbase_decoder_rejects_mixed_order_and_invalid_ohlcv() {
    let mixed = format!(
        "[[{},1,3,2,2.5,10],[{},1,3,2,2.5,10],[{},1,3,2,2.5,10]]",
        start().timestamp(),
        (start() + Duration::minutes(2)).timestamp(),
        (start() + Duration::minutes(1)).timestamp(),
    );
    assert_eq!(
        decode_coinbase_candle_page(&mixed, start(), start() + Duration::minutes(3), 60,),
        Err(CoinbaseCandleError::MixedOrder)
    );
    let invalid = format!("[[{},3,1,2,2.5,10]]", start().timestamp());
    assert_eq!(
        decode_coinbase_candle_page(&invalid, start(), start() + Duration::minutes(1), 60,),
        Err(CoinbaseCandleError::InvalidOhlcv)
    );
}

#[test]
fn coinbase_http_statuses_are_typed_without_endpoint_fallback() {
    assert_eq!(raise_for_status(429), Err(CoinbaseHttpError::RateLimited));
    assert_eq!(raise_for_status(404), Err(CoinbaseHttpError::NotFound));
    assert_eq!(raise_for_status(500), Err(CoinbaseHttpError::ServerError));
    assert!(raise_for_status(200).is_ok());
}

#[test]
fn coinbase_transport_declares_required_user_agent() {
    assert_eq!(COINBASE_USER_AGENT, "lo2cin4bt/2.3.0 (local-research)");
}

#[test]
fn coinbase_nonretryable_http_failure_keeps_page_evidence() {
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(CoinbaseHttpResponse {
            status: 400,
            body: r#"{"message":"invalid request"}"#.to_string(),
            retry_after_seconds: None,
        })]),
        calls: 0,
    };
    let error = run_coinbase_market_data_ingress_with_observer(
        ingress_input(start(), start() + Duration::minutes(2)),
        &mut transport,
        |_| false,
        |_| Ok(()),
    )
    .expect_err("a 400 response must fail closed");
    let message = error.to_string();

    assert!(message.contains("coinbase_http_bad_request"));
    assert!(message.contains("status=400"));
    assert!(message.contains("product_id=BTC-USD"));
    assert!(message.contains("window_start=2024-01-01T00:00:00Z"));
    assert!(message.contains("invalid request"));
}

struct FakeTransport {
    responses: VecDeque<Result<CoinbaseHttpResponse, CoinbaseHttpError>>,
    calls: usize,
}

impl CoinbaseCandleTransport for FakeTransport {
    fn fetch_candles(
        &mut self,
        _product_id: &str,
        _window: &lo2cin4bt_core::coinbase_market_data_ingress::CoinbaseCandleWindow,
        _granularity_seconds: i64,
    ) -> Result<CoinbaseHttpResponse, CoinbaseHttpError> {
        self.calls += 1;
        self.responses
            .pop_front()
            .expect("test response for every request")
    }
}

fn ingress_input(
    start: chrono::DateTime<Utc>,
    end: chrono::DateTime<Utc>,
) -> CoinbaseMarketDataIngressInput {
    CoinbaseMarketDataIngressInput {
        product_id: "BTC-USD".to_string(),
        source_identity: "coinbase:BTC-USD:2024-01".to_string(),
        start,
        end,
        granularity_seconds: 60,
        batch_rows: 1,
        max_live_bytes: COINBASE_MAX_LIVE_BYTES,
        max_attempts: 3,
        cancellation: CoinbaseCancellation {
            token_id: "cancel-1".to_string(),
            checkpoint: "between_batches".to_string(),
        },
    }
}

fn multi_ingress_input(
    start: chrono::DateTime<Utc>,
    end: chrono::DateTime<Utc>,
) -> CoinbaseMultiMarketDataIngressInput {
    CoinbaseMultiMarketDataIngressInput {
        product_ids: vec!["BTC-USD".to_string(), "ETH-USD".to_string()],
        source_identity: "coinbase:BTC-USD,ETH-USD:2024-01".to_string(),
        start,
        end,
        granularity_seconds: 60,
        batch_rows: 1,
        max_live_bytes: COINBASE_MAX_LIVE_BYTES,
        max_attempts: 3,
        cancellation: CoinbaseCancellation {
            token_id: "cancel-multi".to_string(),
            checkpoint: "between_batches".to_string(),
        },
    }
}

fn page_body(start: chrono::DateTime<Utc>, count: usize) -> String {
    let rows = (0..count)
        .map(|index| {
            let timestamp = (start + Duration::minutes(index as i64)).timestamp();
            format!("[{timestamp},1,3,2,2.5,10]")
        })
        .collect::<Vec<_>>();
    format!("[{}]", rows.join(","))
}

fn ok_page(start: chrono::DateTime<Utc>, count: usize) -> CoinbaseHttpResponse {
    CoinbaseHttpResponse {
        status: 200,
        body: page_body(start, count),
        retry_after_seconds: None,
    }
}

#[test]
fn coinbase_ingress_retries_rate_limit_on_same_page_and_streams_batches() {
    let mut transport = FakeTransport {
        responses: VecDeque::from([
            Ok(CoinbaseHttpResponse {
                status: 429,
                body: "{}".to_string(),
                retry_after_seconds: Some(0),
            }),
            Ok(ok_page(start(), 2)),
        ]),
        calls: 0,
    };
    let mut batches: Vec<Vec<CoinbaseCandle>> = Vec::new();
    let mut progress: Vec<CoinbaseIngressProgress> = Vec::new();
    let result = run_coinbase_market_data_ingress_with_observer(
        ingress_input(start(), start() + Duration::minutes(2)),
        &mut transport,
        |event| {
            progress.push(event.clone());
            false
        },
        |batch| {
            batches.push(batch);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(transport.calls, 2);
    assert_eq!(result.attempts_total, 2);
    assert_eq!(result.rows_completed, 2);
    assert_eq!(result.batch_count, 2);
    assert!(result.peak_live_bytes <= COINBASE_MAX_LIVE_BYTES);
    assert_eq!(batches.iter().map(Vec::len).collect::<Vec<_>>(), [1, 1]);
    assert_eq!(progress[0].checkpoint, "between_batches");
    assert_eq!(progress[0].pages_completed, 1);
}

#[test]
fn coinbase_multi_symbol_route_seals_one_shared_artifact_without_python_merge() {
    let start = start();
    let temp = tempdir().unwrap();
    let output = temp.path().join("coinbase-multi.parquet");
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(ok_page(start, 2)), Ok(ok_page(start, 2))]),
        calls: 0,
    };
    let result = run_coinbase_market_data_ingress_multi(
        multi_ingress_input(start, start + Duration::minutes(2)),
        &mut transport,
        |_| false,
        &output,
    )
    .unwrap();
    assert_eq!(result.rows_completed, 4);
    assert_eq!(result.product_ids, vec!["BTC-USD", "ETH-USD"]);
    assert!(result.atomic_publish);
    assert!(output.is_file());
}

#[test]
fn coinbase_ingress_cancels_between_pages_without_requesting_next_page() {
    let mut transport = FakeTransport {
        responses: VecDeque::from([
            Ok(ok_page(start(), 300)),
            Ok(ok_page(start() + Duration::minutes(300), 1)),
        ]),
        calls: 0,
    };
    let mut batches = 0usize;
    let error = run_coinbase_market_data_ingress_with_observer(
        ingress_input(start(), start() + Duration::minutes(301)),
        &mut transport,
        |_event| true,
        |_batch| {
            batches += 1;
            Ok(())
        },
    )
    .expect_err("cancellation must stop before the next page");
    assert_eq!(error, CoinbaseIngressError::Canceled);
    assert_eq!(transport.calls, 1);
    assert_eq!(batches, 300);
}

#[test]
fn coinbase_ingress_rejects_missing_interval_before_publish() {
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(ok_page(start(), 1))]),
        calls: 0,
    };
    let error = run_coinbase_market_data_ingress_with_observer(
        ingress_input(start(), start() + Duration::minutes(2)),
        &mut transport,
        |_event| false,
        |_batch| Ok(()),
    )
    .expect_err("missing second candle must fail closed");
    assert_eq!(
        error,
        CoinbaseIngressError::MissingCandle(start() + Duration::minutes(1))
    );
    assert_eq!(transport.calls, 1);
}

#[test]
fn coinbase_ingress_stops_after_bounded_retry_attempts() {
    let mut transport = FakeTransport {
        responses: VecDeque::from([
            Ok(CoinbaseHttpResponse {
                status: 500,
                body: "{}".to_string(),
                retry_after_seconds: Some(0),
            }),
            Ok(CoinbaseHttpResponse {
                status: 503,
                body: "{}".to_string(),
                retry_after_seconds: Some(0),
            }),
            Ok(CoinbaseHttpResponse {
                status: 429,
                body: "{}".to_string(),
                retry_after_seconds: Some(0),
            }),
        ]),
        calls: 0,
    };
    let error = run_coinbase_market_data_ingress_with_observer(
        ingress_input(start(), start() + Duration::minutes(1)),
        &mut transport,
        |_| false,
        |_batch| Ok(()),
    )
    .expect_err("retry policy must be bounded");
    assert_eq!(
        error,
        CoinbaseIngressError::Http(CoinbaseHttpError::RetryExhausted)
    );
    assert_eq!(transport.calls, 3);
}

#[test]
fn coinbase_ingress_rejects_response_body_over_shared_64_mib_limit() {
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(CoinbaseHttpResponse {
            status: 200,
            body: "x".repeat(COINBASE_MAX_LIVE_BYTES + 1),
            retry_after_seconds: None,
        })]),
        calls: 0,
    };
    let error = run_coinbase_market_data_ingress_with_observer(
        ingress_input(start(), start() + Duration::minutes(1)),
        &mut transport,
        |_| false,
        |_batch| Ok(()),
    )
    .expect_err("oversized provider response must fail before decoding");
    assert!(matches!(
        error,
        CoinbaseIngressError::ResourceLimit { attempted }
            if attempted > COINBASE_MAX_LIVE_BYTES
    ));
    assert_eq!(transport.calls, 1);
}

#[test]
fn coinbase_ingress_seals_arrow_artifact_atomically_with_identity() {
    let scratch = tempdir().unwrap();
    let output = scratch.path().join("coinbase.parquet");
    let mut input = ingress_input(start(), start() + Duration::minutes(2));
    input.batch_rows = 2;
    let mut transport = FakeTransport {
        responses: VecDeque::from([Ok(ok_page(start(), 2))]),
        calls: 0,
    };
    let result =
        run_coinbase_market_data_ingress(input, &mut transport, |_| false, &output).unwrap();
    assert!(output.is_file());
    assert!(std::fs::metadata(&output).unwrap().len() > 0);
    assert_eq!(result.output_contract, COINBASE_INGRESS_CONTRACT);
    assert_eq!(result.connector_id, "coinbase_rust_v1");
    assert_eq!(result.provider_id, "coinbase");
    assert_eq!(
        result.ingress_path,
        Some(output.to_string_lossy().into_owned())
    );
    assert!(result.atomic_publish);
    assert_eq!(result.validation_state, "rust_validated_and_sealed");
}
