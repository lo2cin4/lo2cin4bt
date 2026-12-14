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

pub fn providers(root: &Path, cwd: &Path) -> (String, Value) {
    let result = Command::new(root.join("engine_service_cli.exe"))
        .current_dir(cwd)
        .args(["static-calendar", "XNYS", "2025-01-02", "2025-05-31"])
        .output()
        .unwrap();
    assert!(result.status.success());
    let calendar: Value = serde_json::from_slice(&result.stdout).unwrap();
    let sessions = &calendar["sessions"].as_array().unwrap()[..86];
    let times: Vec<_> = sessions[..85]
        .iter()
        .map(|s| {
            DateTime::parse_from_rfc3339(s["open_utc"].as_str().unwrap())
                .unwrap()
                .timestamp()
        })
        .collect();
    let prices: Vec<_> = (0..85).map(|i| 100 + (i % 20 - 10_i32).abs()).collect();
    let chart = json!({"chart":{"error":null,"result":[{
        "meta":{"symbol":"QQQ","currency":"USD","exchangeTimezoneName":"America/New_York"},
        "timestamp":times,"indicators":{"quote":[{"open":prices,"close":prices,
        "low":vec![99;85],"high":vec![111;85],"volume":vec![1000000;85]}],
        "adjclose":[{"adjclose":prices}]}
    }]}})
    .to_string();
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
                assert!(
                    request.starts_with("GET /v8/finance/chart/QQQ?")
                        && request.contains("interval=1d"),
                    "{request}"
                );
                &chart
            };
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        }
    });
    (origin, sessions[85]["date"].clone())
}

pub fn configs(root: &Path, end: Value) -> [(&'static str, String); 3] {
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
    let wfa = json!({"schema_version":"wfa_run","strategy_run_path":MATRIX,
        "platform":{"workflow_id":"walk_forward_analysis","display_label":"QQQ | Rolling SMA grid | yfinance"},
        "optimizer":{"type":"grid","objectives":["total_return"]},
        "windowing":{"mode":"rolling","size_mode":"fixed","train_size":45,"test_size":20}});
    [(MATRIX, matrix), (SINGLE, strategy.to_string()), (WFA, wfa.to_string())]
}
