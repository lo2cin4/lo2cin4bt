use lo2cin4bt_core::perpetual_account_data::{
    collect, validate_artifact, write_artifact, AccountInputConfig,
};
use serde_json::json;

fn config() -> AccountInputConfig {
    serde_json::from_value(
        json!({"schema_version":"perpetual_account_inputs.v1","mark_interval":"1m"}),
    )
    .unwrap()
}

fn funding(time: i64) -> serde_json::Value {
    json!([{"symbol":"ETHUSDT","fundingTime":time,"fundingRate":"-0.000001230000000001","markPrice":"100.000000000000000001"}])
}

fn bars() -> serde_json::Value {
    json!([
        [0, "100", "101", "99", "100", "0", 59999, "0", 0, "0", "0", "0"],
        [60000, "100", "102", "99", "101", "0", 119999, "0", 0, "0", "0", "0"]
    ])
}

#[test]
fn preserves_settlement_milliseconds_and_decimal_precision() {
    let mut requests = Vec::new();
    let pack = collect(
        &config(),
        &["ETHUSDT".into()],
        0,
        120000,
        200000,
        |kind, _, cursor, _| {
            requests.push((kind.to_string(), cursor));
            Ok(if kind == "fundingRate" {
                funding(60006)
            } else {
                bars()
            })
        },
        &|| false,
    )
    .unwrap();
    assert_eq!(pack.funding[0].funding_time_ms, 60006);
    assert_eq!(pack.funding[0].rate, "-0.000001230000000001");
    assert_eq!(pack.marks[0].available_at_proxy_ms, 60000);
    assert_eq!(pack.strategy_access, "forbidden");
    assert_eq!(requests.len(), 2);
    let root = tempfile::tempdir().unwrap();
    let desc = write_artifact(root.path(), &pack).unwrap();
    validate_artifact(root.path(), &desc, &["ETHUSDT".into()]).unwrap();
    let path = root.path().join(&desc.path);
    let original = std::fs::read(&path).unwrap();
    let mut altered = original;
    altered.push(b' ');
    std::fs::write(path, altered).unwrap();
    assert!(validate_artifact(root.path(), &desc, &["ETHUSDT".into()])
        .unwrap_err()
        .contains("hash/size"));
}

#[test]
fn rejects_missing_mark_duplicate_funding_wrong_symbol_and_empty_funding() {
    for mutation in [
        "gap",
        "duplicate",
        "symbol",
        "empty",
        "decimal",
        "ohlc",
        "outside",
    ] {
        let result = collect(
            &config(),
            &["ETHUSDT".into()],
            0,
            120000,
            200000,
            |kind, _, _, _| {
                let mut value = if kind == "fundingRate" {
                    funding(60006)
                } else {
                    bars()
                };
                match (kind, mutation) {
                    ("markPriceKlines", "gap") => {
                        value.as_array_mut().unwrap().remove(0);
                    }
                    ("markPriceKlines", "ohlc") => value[0][2] = json!("1"),
                    ("fundingRate", "duplicate") => {
                        let row = value[0].clone();
                        value.as_array_mut().unwrap().push(row);
                    }
                    ("fundingRate", "symbol") => value[0]["symbol"] = json!("BTCUSDT"),
                    ("fundingRate", "empty") => value = json!([]),
                    ("fundingRate", "decimal") => value[0]["fundingRate"] = json!("NaN"),
                    ("fundingRate", "outside") => value[0]["fundingTime"] = json!(120000),
                    _ => {}
                }
                Ok(value)
            },
            &|| false,
        );
        assert!(result.is_err(), "accepted {mutation}");
    }
}

#[test]
fn full_funding_page_advances_exactly_one_millisecond() {
    let mut funding_cursors = Vec::new();
    let pack = collect(
        &config(),
        &["ETHUSDT".into()],
        0,
        120000,
        200000,
        |kind, _, cursor, _| {
            if kind == "markPriceKlines" {
                return Ok(bars());
            }
            funding_cursors.push(cursor);
            if cursor == 0 {
                Ok(serde_json::Value::Array(
                    (0..1000).map(|i| funding(i)[0].clone()).collect(),
                ))
            } else {
                Ok(funding(60006))
            }
        },
        &|| false,
    )
    .unwrap();
    assert_eq!(funding_cursors, vec![0, 1000]);
    assert_eq!(pack.funding.len(), 1001);
}

#[test]
fn rejects_cancellation_unclosed_windows_and_unsafe_paths() {
    assert!(collect(
        &config(),
        &["ETHUSDT".into()],
        0,
        120000,
        200000,
        |_, _, _, _| panic!("must not fetch after cancellation"),
        &|| true
    )
    .is_err());
    assert!(collect(
        &config(),
        &["ETHUSDT".into()],
        0,
        120000,
        100000,
        |_, _, _, _| panic!("must not fetch unclosed window"),
        &|| false
    )
    .is_err());
    let pack = collect(
        &config(),
        &["ETHUSDT".into()],
        0,
        120000,
        200000,
        |kind, _, _, _| {
            Ok(if kind == "fundingRate" {
                funding(60006)
            } else {
                bars()
            })
        },
        &|| false,
    )
    .unwrap();
    let root = tempfile::tempdir().unwrap();
    let mut desc = write_artifact(root.path(), &pack).unwrap();
    desc.path = "../perpetual_account_inputs.json".into();
    assert!(validate_artifact(root.path(), &desc, &["ETHUSDT".into()]).is_err());
}
