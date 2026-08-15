use lo2cin4bt_core::market_data_kernel::MarketDataBundleV3;
use serde_json::Value;

const MARKET_DATA_BUNDLE_V3_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);

fn manifest_value() -> Value {
    serde_json::from_str(MARKET_DATA_BUNDLE_V3_FIXTURE).expect("v3 manifest example")
}

#[test]
fn rust_v3_contract_requires_execution_session_price_and_timestamp_identity() {
    let manifest = manifest_value();
    serde_json::from_value::<MarketDataBundleV3>(manifest.clone())
        .expect("complete v3 manifest must deserialize");

    for field in ["session_scope", "price_basis", "timestamp_semantics"] {
        let mut invalid = manifest.clone();
        invalid["execution_stream"]
            .as_object_mut()
            .expect("execution_stream object")
            .remove(field);
        assert!(
            serde_json::from_value::<MarketDataBundleV3>(invalid).is_err(),
            "Rust v3 contract accepted missing {field}"
        );
    }

    for field in [
        "timestamp_convention",
        "interval_boundary",
        "availability_policy",
    ] {
        let mut invalid = manifest.clone();
        invalid["execution_stream"]["timestamp_semantics"]
            .as_object_mut()
            .expect("timestamp_semantics object")
            .remove(field);
        assert!(
            serde_json::from_value::<MarketDataBundleV3>(invalid).is_err(),
            "Rust v3 contract accepted incomplete timestamp_semantics without {field}"
        );
    }
}
