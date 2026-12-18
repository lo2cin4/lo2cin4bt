use super::*;
use crate::yahoo_market_data_ingress::{YahooHttpError, YahooHttpResponse};
use arrow_array::{Float64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use chrono::DateTime;
use std::sync::Arc;

const EXAMPLE: &str = include_str!(
    "../../../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);
const DATES: [&str; 4] = ["2024-03-08", "2024-03-11", "2024-07-03", "2024-07-05"];

fn plan(root: &Path, source: Source) -> IngressPlan {
    let mut manifest: MarketDataBundleV3 = serde_json::from_str(EXAMPLE).unwrap();
    manifest.reference_streams.clear();
    manifest.lineage.references.clear();
    manifest
        .lineage
        .source_units
        .retain(|key, _| matches!(key.as_str(), "execution_rows" | "session_windows.XNYS"));
    manifest.calendars.retain(|key, _| key == "XNYS");
    manifest
        .tables
        .session_windows
        .retain(|key, _| key == "XNYS");
    manifest.tables.reference_rows.clear();
    manifest.tables.eligibility_mapping = None;
    let (provider, connector) = source.identity();
    manifest.execution_stream.symbols = vec!["AAA".into()];
    manifest.execution_stream.provider_id = provider.into();
    manifest.execution_stream.connector_id = connector.into();
    manifest.execution_stream.price_basis = BarPriceBasisV1::Raw;
    manifest.execution_stream.timestamp_semantics = serde_json::from_value(json!({
        "timestamp_convention":"bar_close","interval_boundary":"left_open_right_closed","availability_policy":"bar_close"
    })).unwrap();
    manifest.lineage.execution.connector_id = connector.into();
    let authority = SessionWindowAuthorityInput {
        calendar_id: "XNYS".into(),
        rules_version: manifest.calendars["XNYS"].rules_version.clone(),
        logical_rows_hash: "5f70b9e6178b55ed9303217a06abbf21f3145834e57eb1990a180238391ab0d4".into(),
        table_path: Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/v230/cross-market-replay-v1/tables/session_windows_xnys.parquet")
            .canonicalize().unwrap().to_string_lossy().into_owned(),
    };
    IngressPlan {
        dataset_root: None,
        schema_version: "desktop_market_data_ingress.v1".into(),
        run_id: "ingress-test".into(),
        module: "autorunner".into(),
        output_dir: root.join(provider),
        draft_manifest: manifest,
        session_window_authority: authority,
        reference_calendar_authorities: Vec::new(),
        cash: None,
        source,
        batch_rows: 2,
    }
}

fn file_source(root: &Path, provider: &str) -> Source {
    let mut paths = serde_json::Map::new();
    for (name, value) in [
        ("open", 100.0),
        ("high", 110.0),
        ("low", 90.0),
        ("close", 105.0),
        ("volume", 1000.0),
    ] {
        let path = root.join(format!("{name}.{provider}"));
        if provider == "csv" {
            let rows = DATES.map(|date| format!("{date},{value}\n")).join("");
            fs::write(&path, format!("Time,AAA\n{rows}")).unwrap();
        } else {
            let schema = Arc::new(Schema::new(vec![
                Field::new("Time", DataType::Utf8, false),
                Field::new("AAA", DataType::Float64, false),
            ]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(DATES.to_vec())),
                    Arc::new(Float64Array::from(vec![value; DATES.len()])),
                ],
            )
            .unwrap();
            let mut writer =
                ArrowWriter::try_new(File::create(&path).unwrap(), schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        paths.insert(
            name.into(),
            json!({"path":path,"format":provider,"time_column":"Time"}),
        );
    }
    let request = json!({
        "schema_version":format!("{provider}_market_data_ingress_request.v1"),
        "mode":"wide_ohlcv","source_identity":{"source_id":"execution_1d","provider_id":provider,
            "connector_id":format!("{provider}_rust_v1")},"field_paths":paths,
        "max_decoded_batch_bytes":64 * 1024 * 1024,
        "cancellation":{"token_id":"ingress-test","checkpoint":"between_batches"}
    });
    if provider == "csv" {
        Source::Csv { request }
    } else {
        Source::Parquet { request }
    }
}

fn verify(result: Value, provider: &str) {
    let path = |key: &str| PathBuf::from(result[key].as_str().unwrap());
    let bundle = path("bundle_root");
    let manifest: MarketDataBundleV3 =
        serde_json::from_reader(File::open(bundle.join("manifest.json")).unwrap()).unwrap();
    let report =
        crate::market_data_kernel::replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
            manifest: manifest.clone(),
            bundle_root: bundle.to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .unwrap();
    assert_eq!(report.status, "pass");
    assert_eq!(result["content_hash"], report.content_hash);
    assert_eq!(manifest.tables.execution_rows.row_count, 4);
    assert_eq!(
        manifest.lineage.execution.source_hash,
        manifest.tables.execution_rows.logical_rows_hash
    );
    let health: Value =
        serde_json::from_reader(File::open(path("dataloader_health")).unwrap()).unwrap();
    assert_eq!(health["contract_id"], "lo2cin4bt-app-dataloader-health-v1");
    assert_eq!(
        health["source_list"],
        json!([{"source_id":"market_data","uri":provider,"join_mode":"primary"}])
    );
    let lineage: Value =
        serde_json::from_reader(File::open(path("data_lineage_manifest")).unwrap()).unwrap();
    assert_eq!(
        lineage["contract_id"],
        "lo2cin4bt-app-data-lineage-manifest-v1"
    );
    assert_eq!(
        lineage["consumed_data_snapshot"]["content_hash"],
        format!(
            "sha256:{:x}",
            Sha256::digest(fs::read(bundle.join(&manifest.tables.execution_rows.path)).unwrap())
        )
    );
}

#[test]
fn csv_and_parquet_publish_verified_bundles_and_app_evidence() {
    let root = tempfile::tempdir().unwrap();
    for provider in ["csv", "parquet"] {
        let result = execute(
            plan(root.path(), file_source(root.path(), provider)),
            &|| false,
            &|_| {},
            Some(&mut MockYahoo {
                responses: Default::default(),
            }),
            false,
        )
        .unwrap();
        verify(result, provider);
    }
}

struct MockYahoo {
    responses: std::collections::VecDeque<Result<YahooHttpResponse, YahooHttpError>>,
}

impl YahooChartTransport for MockYahoo {
    fn fetch_chart(
        &mut self,
        symbol: &str,
        _: &YahooChartWindow,
        interval: &str,
    ) -> Result<YahooHttpResponse, YahooHttpError> {
        assert_eq!((symbol, interval), ("AAA", "1d"));
        self.responses
            .pop_front()
            .expect("unexpected mock chart request")
    }
}

fn chart(status: u16) -> YahooHttpResponse {
    let timestamps = [
        "2024-03-08T14:30:00Z",
        "2024-03-11T13:30:00Z",
        "2024-07-03T13:30:00Z",
        "2024-07-05T13:30:00Z",
    ]
    .map(|time| DateTime::parse_from_rfc3339(time).unwrap().timestamp());
    let body = json!({"chart":{"error":null,"result":[{
        "meta":{"symbol":"AAA","currency":"USD","exchangeTimezoneName":"America/New_York"},
        "timestamp":timestamps,
        "indicators":{"quote":[{"open":[100,100,100,100],"high":[110,110,110,110],
            "low":[90,90,90,90],"close":[105,105,105,105],"volume":[1000,1000,1000,1000]}],
            "adjclose":[{"adjclose":[105,105,105,105]}]}
    }]}})
    .to_string();
    YahooHttpResponse {
        status,
        body,
        retry_after_seconds: Some(0),
    }
}

fn yahoo_plan(root: &Path) -> IngressPlan {
    plan(
        root,
        Source::Yahoo {
            start: "2024-03-08T00:00:00Z".into(),
            requested_start: None,
            end_exclusive: "2024-07-06T00:00:00Z".into(),
            source_identity: "test-chart".into(),
            max_attempts: 2,
            common_available: false,
        },
    )
}

#[test]
fn yahoo_mock_retries_then_seals_and_verifies_the_same_calendar() {
    let root = tempfile::tempdir().unwrap();
    let mut mock = MockYahoo {
        responses: [Ok(chart(429)), Ok(chart(200))].into(),
    };
    let result = execute(
        yahoo_plan(root.path()),
        &|| false,
        &|_| {},
        Some(&mut mock),
        false,
    )
    .unwrap();
    assert!(mock.responses.is_empty());
    verify(result, "yfinance");
}

#[test]
fn yahoo_common_start_rejects_a_null_first_bar_before_alignment() {
    let root = tempfile::tempdir().unwrap();
    let mut plan = yahoo_plan(root.path());
    let Source::Yahoo {
        common_available, ..
    } = &mut plan.source
    else {
        unreachable!()
    };
    *common_available = true;
    let mut response = chart(200);
    let mut payload: Value = serde_json::from_str(&response.body).unwrap();
    let quote = &mut payload["chart"]["result"][0]["indicators"]["quote"][0];
    for field in ["open", "high", "low", "close", "volume"] {
        quote[field][0] = Value::Null;
    }
    response.body = payload.to_string();
    let mut mock = MockYahoo {
        responses: [Ok(response)].into(),
    };
    let error = execute(plan, &|| false, &|_| {}, Some(&mut mock), false).unwrap_err();
    assert!(
        error.contains("AAA on 2024-03-08 (index 0) has invalid OHLCV: OHLCV row is null"),
        "{error}"
    );
    assert_eq!(root.path().read_dir().unwrap().count(), 0);
}

#[test]
fn yahoo_error_and_cancellation_leave_no_publication() {
    let root = tempfile::tempdir().unwrap();
    for (responses, expected) in [
        ([Ok(chart(429)), Ok(chart(429))].into(), "429"),
        (
            [Err(YahooHttpError::Network("offline".into()))].into(),
            "offline",
        ),
    ] {
        let mut mock = MockYahoo { responses };
        let error = execute(
            yahoo_plan(root.path()),
            &|| false,
            &|_| {},
            Some(&mut mock),
            false,
        )
        .unwrap_err();
        assert!(error.contains(expected), "{error}");
        assert_eq!(root.path().read_dir().unwrap().count(), 0);
    }
    let error = execute(
        yahoo_plan(root.path()),
        &|| true,
        &|_| {},
        Some(&mut MockYahoo {
            responses: Default::default(),
        }),
        false,
    )
    .unwrap_err();
    assert!(error.contains("canceled"));
    assert_eq!(root.path().read_dir().unwrap().count(), 0);
}
