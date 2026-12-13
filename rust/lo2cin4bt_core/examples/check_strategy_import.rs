//! Compile local CONFIGs through the product service. No data access or execution.
use lo2cin4bt_core::engine_service::handle_engine_service_request;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{fs, path::PathBuf};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut paths = std::env::args_os().skip(1).peekable();
    if paths.peek().is_none() {
        return Err("expected strategy_run.json paths".into());
    }
    let mut failed = false;
    for arg in paths {
        let path = PathBuf::from(arg);
        let content = fs::read_to_string(&path)?;
        let response = handle_engine_service_request(serde_json::from_value(json!({
            "protocol_version":"engine_service.v1","request_id":"import-check",
            "command":"compile_strategy_config","payload":{"content":content,"admission_intent":"new_run"}
        }))?);
        let mut line = json!({"file":path.file_name().unwrap().to_string_lossy(),
            "sha256":format!("{:x}",Sha256::digest(content.as_bytes()))});
        match response.result {
            Some(result) if result["valid"] == true && result["engine_request"].is_object() => {
                line["candidate_count"] = result["candidate_count"].clone();
                line["request_hash"] = result["engine_request"]["request_hash"].clone();
            }
            _ => {
                failed = true;
                line["error"] = json!(response.error);
            }
        }
        println!("{line}");
    }
    if failed {
        return Err("strategy admission failed".into());
    }
    Ok(())
}
