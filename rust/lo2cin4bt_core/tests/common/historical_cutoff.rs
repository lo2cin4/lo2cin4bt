//! Synthetic Yahoo transport and readers for sealed stock and cash evidence.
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

pub(super) const POLICY: &str = "/simulation/cash_quantity_capability/stock_price_basis_policy";
const END: &str = "2026-12-12";
pub(super) const SCORE: &str = "2026-12-11";
pub(super) const START: &str = "2026-12-03";

pub(super) fn config(symbol: &str, first: &str) -> Value {
    let example = include_str!("../../../../backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json");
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

pub(super) fn day(s: &str) -> NaiveDate {
    s.parse().unwrap()
}

pub(super) struct Chart<'a> {
    pub(super) first: &'a str,
    pub(super) cutoff: &'a str,
    pub(super) split: Option<&'a str>,
    pub(super) missing: Option<&'a str>,
    pub(super) calls: &'a Cell<usize>,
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

pub(super) fn execute(
    root: &Path,
    id: &str,
    config: &Value,
    chart: Option<Chart<'_>>,
) -> Result<Value, String> {
    execute_with(
        root,
        id,
        config,
        || {
            let fixture = chart.as_ref().expect("unexpected provider access");
            Chart { ..*fixture }
        },
        chart.is_some(),
    )
}

pub(super) fn execute_with<T: YahooChartTransport>(
    root: &Path,
    id: &str,
    config: &Value,
    transport: impl Fn() -> T,
    expect_early_error: bool,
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
        transport,
    );
    if result.is_err() && expect_early_error {
        assert!(!sealed.get(), "provider rejection was too late: {result:?}");
        assert!(!snapshot(root, id).join("market_data_bundle").exists());
    }
    result
}

pub(super) fn read(path: impl AsRef<Path>) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

pub(super) fn snapshot(root: &Path, id: &str) -> PathBuf {
    root.join("outputs/app/run_snapshots").join(id)
}

pub(super) fn bundle(root: &Path, id: &str) -> PathBuf {
    let dir = snapshot(root, id);
    let pin = read(dir.join("market_data_bundle_ref.json"));
    dir.join("market_data_bundle")
        .join(pin["bundle_id"].as_str().unwrap())
}

pub(super) fn pin(root: &Path, id: &str, c: &mut Value) {
    let r = read(snapshot(root, id).join("market_data_bundle_ref.json"));
    c["data"]["sealed_bundle_reuse"] =
        json!({"source_run_id":id,"bundle_id":r["bundle_id"],"content_hash":r["content_hash"]});
}

pub(super) fn account_table(root: &Path, id: &str, kind: &str) -> SerializedFileReader<fs::File> {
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

pub(super) fn fills(root: &Path, id: &str) -> Vec<Value> {
    fill_records(root, id)
        .into_iter()
        .map(|f| {
            json!([
                f["side"],
                f["price_atoms"],
                f["quantity_atoms"],
                f["fee_atoms"],
                f["cash_atoms"]
            ])
        })
        .collect()
}

pub(super) fn fill_records(root: &Path, id: &str) -> Vec<Value> {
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
            Some(serde_json::from_str(text("projection_json")).unwrap())
        })
        .collect()
}

pub(super) fn marks(root: &Path, id: &str) -> Vec<[i128; 5]> {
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

pub(super) fn actions(dir: &Path) -> Vec<(String, f64, f64)> {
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

pub(super) fn fixture(calls: &Cell<usize>) -> Chart<'_> {
    Chart {
        first: START,
        cutoff: SCORE,
        split: None,
        missing: None,
        calls,
    }
}
