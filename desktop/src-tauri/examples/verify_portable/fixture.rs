//! Only the external providers are fixtures. The installed Rust binaries handle
//! market data ingress, simulation, publication, reads and screenshot capture.
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use chrono::DateTime;
use serde_json::{json, Value};

pub const SINGLE: &str = "workspace/runs/single.json";
pub const MATRIX: &str = "workspace/runs/matrix.json";
pub const MARGIN: &str = "workspace/runs/margin.json";
pub const CASH: &str = "workspace/runs/cash.json";
pub const WFA: &str = "workspace/wfa/grid.json";

// The loopback model must receive complete, parseable JSON for both tool
// results. A truncated index cannot pass the second turn.
fn catalog_chat(payload: Value) -> String {
    let tool = "lo2cin4bt_strategy_capabilities";
    let messages = payload["messages"].as_array().unwrap();
    let tools = payload["tools"].as_array().unwrap();
    assert!(tools.iter().any(|item| item["function"]["name"] == tool
        && item["function"]["parameters"]["properties"]["id"]["type"] == "string"));
    let replies: Vec<_> = messages.iter().filter(|msg| msg["role"] == "tool")
        .map(|msg| serde_json::from_str::<Value>(msg["content"].as_str().unwrap()).unwrap())
        .collect();
    let message = if replies.is_empty() {
        let call = |id: &str, args: Value| json!({"id":id,"type":"function",
            "function":{"name":tool,"arguments":args.to_string()}});
        json!({"role":"assistant","content":"","tool_calls":[
            call("index",json!({})),call("detail",json!({"id":"FirstBreakout"}))]})
    } else {
        assert_eq!(replies.len(), 2);
        assert!(replies[0]["building_blocks"].as_array().unwrap().iter()
            .any(|item| item[0] == "composition_correlation_matrix.v1"));
        assert_eq!(replies[1]["block"]["fragment"]["method"], "fixed_expiry_breakout");
        json!({"role":"assistant","content":"Catalog verified"})
    };
    json!({"choices":[{"message":message}]}).to_string()
}

pub fn providers(engine: &Path, cwd: &Path) -> (String, Value) {
    let result = Command::new(engine)
        .current_dir(cwd)
        .args(["static-calendar", "XNYS", "2025-01-02", "2025-05-31"])
        .output()
        .unwrap();
    assert!(result.status.success());
    let calendar: Value = serde_json::from_slice(&result.stdout).unwrap();
    let sessions = &calendar["sessions"].as_array().unwrap()[..86];
    let times: Vec<_> = sessions
        .iter()
        .map(|s| {
            DateTime::parse_from_rfc3339(s["open_utc"].as_str().unwrap())
                .unwrap()
                .timestamp()
        })
        .collect();
    // Native stock accounts also fetch the post-window split evidence.
    let chart = move |request: &str| {
        let path = request.split_whitespace().nth(1).unwrap();
        let url = reqwest::Url::parse(&format!("http://localhost{path}")).unwrap();
        let symbol = url.path().strip_prefix("/v8/finance/chart/").unwrap();
        assert!(matches!(symbol, "QQQ" | "SPY"));
        let bound = |key| {
            url.query_pairs()
                .find(|(name, _)| name == key)
                .unwrap()
                .1
                .parse::<i64>()
                .unwrap()
        };
        let window = bound("period1")..bound("period2");
        let bars: Vec<_> = times.iter().filter(|t| window.contains(*t)).collect();
        let n = bars.len();
        let prices: Vec<_> = (0..n).map(|i| 100 + (i % 20).abs_diff(10)).collect();
        json!({"chart":{"error":null,"result":[{
            "meta":{"symbol":symbol,"currency":"USD","exchangeTimezoneName":"America/New_York"},
            "timestamp":bars,"events":{"splits":{},"dividends":{}},
            "indicators":{"quote":[{"open":prices,"close":prices,
            "low":vec![99;n],"high":vec![111;n],"volume":vec![1000000;n]}],
            "adjclose":[{"adjclose":prices}]}
        }]}}).to_string()
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(&stream);
            let mut request = String::new();
            reader.read_line(&mut request).unwrap();
            let mut length = 0;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header.trim().is_empty() { break; }
                if let Some(n) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = n.trim().parse::<usize>().unwrap();
                }
            }
            let reply;
            let body = if request.starts_with("POST /v1/chat/completions ") {
                assert!((1..=1024*1024).contains(&length));
                let mut payload = vec![0; length];
                reader.read_exact(&mut payload).unwrap();
                reply = catalog_chat(serde_json::from_slice(&payload).unwrap());
                reply.as_str()
            } else if request.starts_with("GET /api/tags ") {
                r#"{"models":[{"name":"fixture-chat:latest"}]}"#
            } else {
                assert!(request.starts_with("GET ") && request.contains("interval=1d"), "{request}");
                reply = chart(&request);
                reply.as_str()
            };
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        }
    });
    (origin, sessions[85]["date"].clone())
}

pub fn configs(root: &Path, end: Value) -> [(&'static str, String); 5] {
    let mut margin = super::read(&root.join("backtester/contracts/strategy/examples/strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json"));
    // Keep the first bar as the prior close for the margin account.
    margin["data"]["start_date"] = json!("2025-01-03");
    margin["data"]["end_date"] = end.clone();
    margin["metadata"]["strategy_id"] = json!("portable_margin");
    margin["platform"]["display_label"] = json!("SPY QQQ | Synthetic monthly spread | yfinance");
    margin["platform"]["run_type"] = json!("test");
    let mut strategy = super::read(&root.join("backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"));
    let data = &mut strategy["data"];
    data.as_object_mut().unwrap().remove("benchmark");
    data.as_object_mut().unwrap().remove("tradable_benchmark");
    data["start_date"] = json!("2025-01-02");
    data["end_date"] = end;
    strategy["metadata"] = json!({"strategy_id":"portable_matrix","local_research_only":true,
        "notes":["Synthetic OHLCV for offline release testing."]});
    strategy["platform"]["display_label"] = json!("QQQ | Synthetic SMA grid | yfinance");
    strategy["platform"]["run_type"] = json!("test");
    let cash_account = strategy["simulation"].clone();
    strategy["simulation"] =
        json!({"account":{"starting_balance":10000.0,"balance_mode":"normalized_equity"}});
    strategy["combo_limits"] = json!({});
    strategy["parameter_domains"] = json!({"short_ma":{"type":"set","values":[2,5]}});
    strategy["computed_fields"][1]["period"] = json!(9);
    let matrix = strategy.to_string();
    strategy["platform"]["workflow_id"] = json!("single_backtest");
    strategy["platform"]["display_label"] = json!("QQQ | Synthetic SMA cross | yfinance");
    strategy["metadata"]["strategy_id"] = json!("portable_single");
    strategy["computed_fields"][0]["period"] = json!(3);
    strategy["parameter_domains"] = json!({});
    let mut cash = strategy.clone();
    cash["simulation"] = cash_account;
    // Cross before the final synthetic session so the exit has a next-bar open.
    cash["computed_fields"][0]["period"] = json!(2);
    cash["computed_fields"][1]["period"] = json!(5);
    cash["metadata"]["strategy_id"] = json!("portable_cash");
    let wfa = json!({"schema_version":"wfa_run","strategy_run_path":MATRIX,
        "platform":{"workflow_id":"walk_forward_analysis","display_label":"QQQ | Rolling SMA grid | yfinance"},
        "optimizer":{"type":"grid","objectives":["total_return"]},
        "windowing":{"mode":"rolling","size_mode":"fixed","train_size":45,"test_size":20}});
    [
        (MATRIX, matrix),
        (SINGLE, strategy.to_string()),
        (WFA, wfa.to_string()),
        (MARGIN, margin.to_string()),
        (CASH, cash.to_string()),
    ]
}

pub const SECTIONS: [&str; 5] = [
    "cash_valuation", "cash_financial_events", "cash_orders", "cash_fills", "cash_trade_cycles",
];

pub fn check_section(body: &Value, run: &str, id: &str, section: &str) {
    assert_eq!(body["run_id"], run);
    assert_eq!(body["candidate_id"], id);
    assert_eq!(body["section"], section);
    let rows = &body["rows"];
    let page = &body["pagination"];
    match section {
        "cash_valuation" => {
            assert_eq!(body["schema_version"], "cash_valuation_detail.v1");
            assert_eq!(body["contract_id"], "lo2cin4bt.cash_valuation_detail.v1");
            assert_eq!(body["artifact"]["schema_version"], "cash_valuation_series.v1");
            assert_eq!(page["stable_order"], "committed_series_order");
            assert!(rows[0]["nav_atoms"].is_string());
            assert!(rows[0]["stable_mark_event_id"].is_string());
        }
        "cash_financial_events" => {
            assert_eq!(body["schema_version"], "cash_financial_detail.v1");
            assert_eq!(body["contract_id"], "lo2cin4bt.cash_financial_detail.v1");
            assert_eq!(body["detail_availability"], "full");
            assert_eq!(page["stable_order"], "committed_event_order");
            for key in ["orders", "fills", "marks"] {
                assert!(rows[key].is_array());
            }
            assert!(["orders","fills","marks"].iter().any(|&k| rows[k][0]["stable_event_id"].is_string()));
        }
        _ => {
            assert_eq!(body["available"], true);
            assert!(page["row_count"].as_u64().unwrap() > 0);
            assert!(page["has_next"].is_boolean());
            assert!(page["offset"].is_u64());
            let key = match section {
                "cash_orders" => "order_id",
                "cash_fills" => "fill_id",
                "cash_trade_cycles" => "cycle_id",
                _ => panic!("Unexpected account section"),
            };
            assert!(rows[0][key].is_string());
        }
    }
}
