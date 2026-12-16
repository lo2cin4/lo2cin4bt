//! QID-20261216-214723 — Yahoo daily stock ingress, MDBv3 and native cash replay.
use chrono::{DateTime, NaiveDate, Utc};
use lo2cin4bt_core::{
    engine_service::run_with_yahoo_transport,
    static_exchange_calendars::{static_sessions_in_range, StaticCalendarId},
    yahoo_market_data_ingress::{
        YahooChartTransport, YahooChartWindow, YahooHttpError, YahooHttpResponse,
    },
};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::Field;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    cell::Cell,
    fs,
    path::{Path, PathBuf},
};

const POLICY: &str = "/simulation/cash_quantity_capability/stock_price_basis_policy";
const BATCH: &str = "20261216_192217_756560";
const END: &str = "2026-12-12";
const SCORE: &str = "2026-12-11";
const START: &str = "2026-12-03";

fn config(symbol: &str, first: &str) -> Value {
    let example = include_str!("../../../backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json");
    let mut c: Value = serde_json::from_str(&example.replace("QQQ", symbol)).unwrap();
    c["platform"]["workflow_id"] = json!("single_backtest");
    c["data"]["start_date"] = json!(first);
    c["data"]["end_date"] = json!(END);
    c["data"]["evaluation_policy"] =
        json!({"contract_version":"evaluation-policy.v1","start_mode":"cold_start"});
    c["data"]["evaluation_window"] =
        json!({"history_start":first,"score_start":first,"score_end":SCORE});
    c["data"].as_object_mut().unwrap().remove("benchmark");
    c["data"]
        .as_object_mut()
        .unwrap()
        .remove("tradable_benchmark");
    c["parameter_domains"] = json!({});
    c["combo_limits"] = json!({});
    c["computed_fields"][0]["period"] = json!(1);
    c["computed_fields"][1]["period"] = json!(3);
    c["fill_model"]["cost"] = json!({"slippage":0.0,"transaction_cost":0.0});
    let cap = &mut c["simulation"]["cash_quantity_capability"];
    cap["fee_model"]["notional_bps"] = json!(0);
    cap["slippage_model"]["bps"] = json!(0);
    cap["raw_price_source"]["source_identity"] =
        json!(format!("yfinance_v1:{symbol}:provider_split_adjusted"));
    cap["stock_price_basis_policy"] = json!({
        "schema_version":"stock_price_basis_authoring.v2",
        "provider_quote_basis":"provider_split_adjusted",
        "decision_basis":"provider_split_dividend_adjusted",
        "execution_transform":"restore_historical_share_units",
        "source_unit_policy":"split_adjusted_prices_dividends_volume_to_asof.v1",
        "derived_price_normalization":"simulation_price_grid_half_up.v1",
        "basis_asof_policy":"historical_cutoff","basis_asof_date":SCORE
    });
    c
}

fn day(s: &str) -> NaiveDate {
    s.parse().unwrap()
}

struct Chart<'a> {
    first: &'a str,
    cutoff: &'a str,
    split: Option<&'a str>,
    missing: Option<&'a str>,
    calls: &'a Cell<usize>,
}

impl YahooChartTransport for Chart<'_> {
    fn fetch_chart(
        &mut self,
        symbol: &str,
        window: &YahooChartWindow,
        interval: &str,
    ) -> Result<YahooHttpResponse, YahooHttpError> {
        self.calls.set(self.calls.get() + 1);
        assert_eq!(interval, "1d");
        let historical = self.cutoff != "retrieval_time";
        let (from, to) = if historical {
            assert_eq!(window.start.date_naive(), day(self.first));
            assert_eq!(
                window.end_exclusive.date_naive(),
                day(self.cutoff).succ_opt().unwrap()
            );
            (day(self.first), day(self.cutoff))
        } else {
            (
                window.start.date_naive(),
                window
                    .end_exclusive
                    .date_naive()
                    .pred_opt()
                    .unwrap()
                    .min(day(SCORE)),
            )
        };
        let mut times = Vec::new();
        let mut open = Vec::new();
        let mut close = Vec::new();
        let mut events = json!({"splits":{},"dividends":{}});
        for session in static_sessions_in_range(StaticCalendarId::Xnys, from, to).unwrap() {
            let date = session.session_label.as_str();
            let timestamp = session.open_utc.timestamp();
            if self.missing == Some("first") && times.is_empty() && date == self.first {
                continue;
            }
            if self.split == Some(date) {
                events["splits"][timestamp.to_string()] =
                    json!({"date":timestamp,"numerator":1,"denominator":4,"splitRatio":"1:4"});
            }
            if symbol == "GLD" && date == "2026-12-10" {
                events["dividends"][timestamp.to_string()] =
                    json!({"date":timestamp,"amount":0.25});
            }
            let price = match date {
                "2026-12-03" => 105,
                "2026-12-04" => 102,
                "2026-12-07" => 97,
                _ => 100,
            };
            times.push(timestamp);
            open.push(100);
            close.push(if self.missing == Some(date) {
                Value::Null
            } else {
                json!(price)
            });
        }
        // Provider over-delivers an unfinished, out-of-scope session.
        if historical {
            let late = "2026-12-15T14:30:00Z"
                .parse::<DateTime<Utc>>()
                .unwrap()
                .timestamp();
            times.push(late);
            events["splits"][late.to_string()] = json!({"date":late,"numerator":5,"denominator":1});
            open.push(100);
            close.push(Value::Null);
        }
        let n = times.len();
        let body = json!({"chart":{"error":null,"result":[{
            "meta":{"symbol":symbol,"currency":"USD","exchangeTimezoneName":"America/New_York"},
            "timestamp":times,"events":events,
            "indicators":{"quote":[{"open":open,"high":vec![110;n],"low":vec![95;n],
                "close":close,"volume":vec![1_000_000;n]}],"adjclose":[{"adjclose":close}]}
        }]}})
        .to_string();
        Ok(YahooHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })
    }
}

fn execute(
    root: &Path,
    id: &str,
    config: &Value,
    chart: Option<Chart<'_>>,
) -> Result<Value, String> {
    let path = root.join(format!("{id}.json"));
    let content = config.to_string();
    fs::write(&path, &content).unwrap();
    let admission = json!({"schema_version":"execution_dependencies.v1",
        "config_sha256":format!("{:x}",Sha256::digest(content.as_bytes())),
        "strategy_sha256":null,"formulas":{}});
    let sealed = Cell::new(false);
    let result = run_with_yahoo_transport(
        json!({"content":content,"repo_root":root,"run_id":id,
        "admission":admission,"config_path":path,"config_filename":format!("{id}.json"),
        "server_session_id":"test","owner_pid":std::process::id()}),
        &|event| {
            if event["step"] == "market_data_seal" {
                sealed.set(true);
            }
        },
        || {
            let fixture = chart.as_ref().expect("unexpected provider access");
            Chart { ..*fixture }
        },
    );
    if result.is_err() && chart.is_some() {
        assert!(!sealed.get(), "provider rejection was too late: {result:?}");
        assert!(!snapshot(root, id).join("market_data_bundle").exists());
    }
    result
}

fn read(path: impl AsRef<Path>) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn snapshot(root: &Path, id: &str) -> PathBuf {
    root.join("outputs/app/run_snapshots").join(id)
}

fn bundle(root: &Path, id: &str) -> PathBuf {
    let dir = snapshot(root, id);
    let pin = read(dir.join("market_data_bundle_ref.json"));
    dir.join("market_data_bundle")
        .join(pin["bundle_id"].as_str().unwrap())
}

fn pin(root: &Path, id: &str, c: &mut Value) {
    let r = read(snapshot(root, id).join("market_data_bundle_ref.json"));
    c["data"]["sealed_bundle_reuse"] =
        json!({"source_run_id":id,"bundle_id":r["bundle_id"],"content_hash":r["content_hash"]});
}

fn account_table(root: &Path, id: &str, kind: &str) -> SerializedFileReader<fs::File> {
    let app = root.join("outputs/app");
    let package = read(app.join(format!("result_packages/{id}.json")));
    let record = package["artifacts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["artifact_type"] == kind)
        .unwrap();
    let file = fs::File::open(app.join(record["relative_path"].as_str().unwrap())).unwrap();
    SerializedFileReader::new(file).unwrap()
}

fn fills(root: &Path, id: &str) -> Vec<Value> {
    let reader = account_table(root, id, "cash_execution_projection.v1");
    reader
        .get_row_iter(None)
        .unwrap()
        .filter_map(|row| {
            let row = row.unwrap();
            let text = |key: &str| {
                let (_, Field::Str(value)) = row
                    .get_column_iter()
                    .find(|(name, _)| *name == key)
                    .unwrap()
                else {
                    panic!("missing {key}")
                };
                value.as_str()
            };
            if text("record_kind") != "fill" {
                return None;
            }
            let f: Value = serde_json::from_str(text("projection_json")).unwrap();
            Some(json!([
                f["side"],
                f["price_atoms"],
                f["quantity_atoms"],
                f["fee_atoms"],
                f["cash_atoms"]
            ]))
        })
        .collect()
}

fn marks(root: &Path, id: &str) -> Vec<[i128; 5]> {
    let reader = account_table(root, id, "cash_valuation_series.v1");
    reader
        .get_row_iter(None)
        .unwrap()
        .map(|row| {
            let row = row.unwrap();
            [
                "position_quantity_atoms",
                "mark_price_atoms",
                "market_value_atoms",
                "cash_atoms",
                "nav_atoms",
            ]
            .map(|key| {
                let (_, Field::Str(value)) = row
                    .get_column_iter()
                    .find(|(name, _)| *name == key)
                    .unwrap()
                else {
                    panic!("missing {key}")
                };
                value.parse().unwrap()
            })
        })
        .collect()
}

fn actions(dir: &Path) -> Vec<(String, f64, f64)> {
    let m = read(dir.join("manifest.json"));
    let path = m["tables"]["stock_basis_action_evidence"]["path"]
        .as_str()
        .unwrap();
    let reader = SerializedFileReader::new(fs::File::open(dir.join(path)).unwrap()).unwrap();
    reader
        .get_row_iter(None)
        .unwrap()
        .filter_map(|row| {
            let row = row.unwrap();
            let get = |key: &str| {
                row.get_column_iter()
                    .find(|(name, _)| *name == key)
                    .unwrap()
                    .1
            };
            let (Field::Str(date), Field::Double(split), Field::Double(dividend)) =
                (get("session_label"), get("stock_splits"), get("dividends"))
            else {
                panic!("missing stock evidence")
            };
            (*split != 0.0 || *dividend != 0.0).then(|| (date.clone(), *split, *dividend))
        })
        .collect()
}

fn fixture(calls: &Cell<usize>) -> Chart<'_> {
    Chart {
        first: START,
        cutoff: SCORE,
        split: None,
        missing: None,
        calls,
    }
}

#[test]
fn gld_20261216_192217_756560_seals_through_friday_and_replays_without_a_transport() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let first = "2004-11-18";
    let mut c = config("GLD", first);
    let calls = Cell::new(0);
    let before = Utc::now();
    let result = execute(
        root,
        BATCH,
        &c,
        Some(Chart {
            first,
            ..fixture(&calls)
        }),
    )
    .unwrap();
    assert_eq!(result["status"], "completed");
    assert_eq!(calls.get(), 1);
    let dir = bundle(root, BATCH);
    let m = read(dir.join("manifest.json"));
    let stock = &m["tables"]["stock_basis_action_evidence"];
    let p = &stock["stock_price_basis_policy"];
    let audit = &p["basis_tail"];
    let received = audit["retrieved_at_utc"]
        .as_str()
        .unwrap()
        .parse::<DateTime<Utc>>()
        .unwrap();
    assert!((before..=Utc::now()).contains(&received));
    assert_eq!(p["schema_version"], "stock_price_basis_policy.v3");
    assert_eq!(p["basis_asof"], SCORE);
    assert_eq!(audit["basis_asof_policy"], "historical_cutoff");
    assert_eq!(audit["score_end"], SCORE);
    assert_eq!(audit["end_exclusive"], "2026-12-12T00:00:00+00:00");
    assert_eq!(audit["timezone"], "America/New_York");
    assert_eq!(audit["engine_version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(
        audit["contract_sha256"],
        format!(
            "{:x}",
            Sha256::digest(include_bytes!(
                "../../../backtester/contracts/runtime/engine-request-v2.schema.json"
            ))
        )
    );
    assert_eq!(audit["receipts"], json!([]));
    let receipt = &p["source_cache_units"][0];
    let bytes = fs::read(
        dir.parent()
            .unwrap()
            .join(receipt["path"].as_str().unwrap()),
    )
    .unwrap();
    assert_eq!(receipt["sha256"], format!("{:x}", Sha256::digest(&bytes)));
    assert_eq!(receipt["retrieved_at_utc"], audit["retrieved_at_utc"]);
    let n = static_sessions_in_range(StaticCalendarId::Xnys, day(first), day(SCORE))
        .unwrap()
        .len();
    assert_eq!(stock["row_count"], n);
    assert_eq!(m["tables"]["execution_rows"]["row_count"], n);
    assert_eq!(actions(&dir), vec![("2026-12-10".into(), 0.0, 0.25)]);
    pin(root, BATCH, &mut c);
    execute(root, "offline", &c, None).unwrap();
    let replay = bundle(root, "offline");
    assert_eq!(m, read(replay.join("manifest.json")));
    for key in [
        "execution_rows",
        "stock_basis_action_evidence",
        "cash_execution_evidence",
    ] {
        let table = &m["tables"][key];
        let path = table["path"].as_str().unwrap();
        assert_eq!(table["logical_rows_hash"].as_str().unwrap().len(), 64);
        assert_eq!(
            fs::read(dir.join(path)).unwrap(),
            fs::read(replay.join(path)).unwrap()
        );
    }
    let original = marks(root, BATCH);
    assert!(original.iter().any(|row| row[0] > 0));
    assert_eq!(original, marks(root, "offline"));
    let executed = fills(root, BATCH);
    assert!(!executed.is_empty());
    assert_eq!(executed, fills(root, "offline"));
    println!(
        "GLD receipt {audit} basis_asof={} source_sha256={} seal={} sessions={n}",
        p["basis_asof"], receipt["sha256"], m["seal"]["content_hash"]
    );
}

#[test]
fn retrieval_time_preserves_explicit_earlier_score_end_and_separate_tail() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let mut c = config("SH", START);
    c["data"]["end_date"] = json!("2026-12-10");
    c["data"]["evaluation_window"]["score_end"] = json!("2026-12-08");
    let p = c.pointer_mut(POLICY).unwrap();
    p["basis_asof_policy"] = json!("retrieval_time");
    p.as_object_mut().unwrap().remove("basis_asof_date");
    let calls = Cell::new(0);
    let before = Utc::now();
    execute(
        root,
        "legacy",
        &c,
        Some(Chart {
            cutoff: "retrieval_time",
            ..fixture(&calls)
        }),
    )
    .unwrap();
    assert_eq!(calls.get(), 2);
    let m = read(bundle(root, "legacy").join("manifest.json"));
    let p = &m["tables"]["stock_basis_action_evidence"]["stock_price_basis_policy"];
    let audit = &p["basis_tail"];
    assert_eq!(audit["score_end"], "2026-12-08");
    assert_eq!(audit["end_exclusive"], "2026-12-10T00:00:00+00:00");
    assert_eq!(audit["receipts"].as_array().unwrap().len(), 1);
    let asof = p["basis_asof"]
        .as_str()
        .unwrap()
        .parse::<DateTime<Utc>>()
        .unwrap();
    let retrieved = audit["retrieved_at_utc"]
        .as_str()
        .unwrap()
        .parse::<DateTime<Utc>>()
        .unwrap();
    assert!(before <= asof && asof <= retrieved && retrieved <= Utc::now());
}

#[test]
fn sh_reverse_split_preserves_exact_quantity_price_and_value() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let mut c = config("SH", START);
    let calls = Cell::new(0);
    execute(
        root,
        "reverse",
        &c,
        Some(Chart {
            split: Some("2026-12-10"),
            ..fixture(&calls)
        }),
    )
    .unwrap();
    assert_eq!(
        actions(&bundle(root, "reverse")),
        vec![("2026-12-10".into(), 0.25, 0.0)]
    );
    let values = marks(root, "reverse");
    let n = values.len();
    // $1,000,000 invested on Dec 9. Price scale 2, quantity scale 6, money scale 8.
    let (before, after) = (values[n - 3], values[n - 2]);
    assert_eq!((before[0], before[1]), (40_000_000_000, 2500));
    assert_eq!((after[0], after[1]), (10_000_000_000, 10000));
    for row in [before, after] {
        assert_eq!(row[0] * row[1], row[2]);
        assert_eq!(row[2], 100_000_000_000_000);
    }
    pin(root, "reverse", &mut c);
    execute(root, "offline", &c, None).unwrap();
    assert_eq!(values, marks(root, "offline"));
    assert_eq!(fills(root, "reverse"), fills(root, "offline"));
    assert_eq!(
        actions(&bundle(root, "reverse")),
        actions(&bundle(root, "offline"))
    );
}

#[test]
fn validation_only_split_affects_restoration_without_extending_execution() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let mut c = config("SH", START);
    let calls = Cell::new(0);
    let later = "2026-12-14";
    // A wider provider envelope must not extend the scored or required range.
    c["data"]["end_date"] = json!("2026-12-16");
    c.pointer_mut(POLICY).unwrap()["basis_asof_date"] = json!(later);
    execute(
        root,
        "tail",
        &c,
        Some(Chart {
            cutoff: later,
            split: Some(later),
            ..fixture(&calls)
        }),
    )
    .unwrap();
    let dir = bundle(root, "tail");
    let m = read(dir.join("manifest.json"));
    let stock = &m["tables"]["stock_basis_action_evidence"];
    assert_eq!(stock["stock_price_basis_policy"]["basis_asof"], later);
    assert_eq!(
        stock["stock_price_basis_policy"]["basis_tail"]["score_end"],
        SCORE
    );
    assert_eq!(stock["row_count"], 8);
    assert_eq!(m["tables"]["execution_rows"]["row_count"], 7);
    assert_eq!(actions(&dir), vec![(later.into(), 0.25, 0.0)]);
    assert_eq!(marks(root, "tail").last().unwrap()[1], 2500);
    pin(root, "tail", &mut c);
    execute(root, "replay-tail", &c, None).unwrap();
    assert_eq!(marks(root, "tail"), marks(root, "replay-tail"));
    c.pointer_mut(POLICY).unwrap()["basis_asof_date"] = json!(SCORE);
    let error = execute(root, "changed", &c, None).unwrap_err();
    assert!(error.contains("basis_asof"), "{error}");
}

#[test]
fn missing_execution_or_basis_prices_fail_before_sealing() {
    for (issue, cutoff) in [
        ("2026-12-10", SCORE),
        ("2026-12-14", "2026-12-14"),
        ("first", SCORE),
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut c = config("GLD", START);
        c.pointer_mut(POLICY).unwrap()["basis_asof_date"] = json!(cutoff);
        let calls = Cell::new(0);
        let error = execute(
            root.path(),
            "bad",
            &c,
            Some(Chart {
                missing: Some(issue),
                cutoff,
                ..fixture(&calls)
            }),
        )
        .unwrap_err();
        let date = if issue == "first" { START } else { issue };
        let range = format!("{START}..{}", day(cutoff).succ_opt().unwrap());
        for part in ["GLD", date, "close", "adjclose", &range] {
            assert!(error.contains(part), "{error}");
        }
        assert_eq!(calls.get(), 1);
    }
}

#[test]
fn invalid_or_ambiguous_cutoffs_fail_before_acquisition() {
    for (mode, date, expected) in [
        ("historical_cutoff", Some("2026-12-10"), "score_end"),
        ("historical_cutoff", Some("2026-02-29"), "basis_asof_date"),
        ("historical_cutoff", Some("2026-2-01"), "basis_asof_date"),
        ("historical_cutoff", None, "basis_asof_date"),
        ("retrieval_time", Some(SCORE), "basis_asof_date"),
        ("guess", None, "basis_asof_policy"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut c = config("GLD", START);
        let p = c.pointer_mut(POLICY).unwrap();
        p["basis_asof_policy"] = json!(mode);
        if let Some(date) = date {
            p["basis_asof_date"] = json!(date);
        } else {
            p.as_object_mut().unwrap().remove("basis_asof_date");
        }
        let error = execute(root.path(), "invalid", &c, None).unwrap_err();
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn tampering_with_one_byte_of_a_table_or_receipt_blocks_reuse() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let mut c = config("GLD", START);
    let calls = Cell::new(0);
    execute(root, "source", &c, Some(fixture(&calls))).unwrap();
    pin(root, "source", &mut c);
    let dir = bundle(root, "source");
    let m = read(dir.join("manifest.json"));
    let stock = &m["tables"]["stock_basis_action_evidence"];
    let receipt = &stock["stock_price_basis_policy"]["source_cache_units"][0];
    for (id, path) in [
        ("bad-stock", dir.join(stock["path"].as_str().unwrap())),
        (
            "bad-raw",
            dir.parent()
                .unwrap()
                .join(receipt["path"].as_str().unwrap()),
        ),
        ("bad-seal", dir.join("manifest.json")),
    ] {
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 1;
        fs::write(&path, &bytes).unwrap();
        let error = execute(root, id, &c, None).unwrap_err();
        assert!(error.contains("SHA-256"), "{error}");
        assert!(!snapshot(root, id).join("market_data_bundle").exists());
        bytes[0] ^= 1;
        fs::write(path, bytes).unwrap();
    }
}
