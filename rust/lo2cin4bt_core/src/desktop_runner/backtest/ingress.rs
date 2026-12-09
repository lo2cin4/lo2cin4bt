use std::path::{Path, PathBuf};

use serde_json::{json, Map, Value};

use super::Submission;

const TEMPLATE: &str = include_str!(
    "../../../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);

const OHLCV: [&str; 5] = ["open", "high", "low", "close", "volume"];

fn file_path(value: &Value) -> &Value {
    if value.is_string() {
        value
    } else {
        &value["path"]
    }
}

fn format(path: &Path) -> Result<&'static str, String> {
    match path
        .extension()
        .and_then(|ext| ext.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("csv") => Ok("csv"),
        Some("parquet" | "pq") => Ok("parquet"),
        _ => Err("File execution requires CSV or Parquet OHLCV inputs".into()),
    }
}

pub(super) fn resolve_file_provider(config: &mut Value) -> Result<(), String> {
    let data = &mut config["data"];
    let provider = data["provider"]
        .as_str()
        .or_else(|| data["source"].as_str());
    if provider != Some("file") {
        return Ok(());
    }
    let path = file_path(&data["open"])
        .as_str()
        .ok_or("Missing file input path")?;
    let provider = format(Path::new(path.trim()))?;
    let binding = data["stream_binding"]["execution_stream_id"].clone();
    let stream = data["bar_time"]["streams"]
        .as_array_mut()
        .and_then(|streams| {
            streams
                .iter_mut()
                .find(|stream| stream["stream_id"] == binding)
        })
        .ok_or("Missing bound execution stream")?;
    if stream["source"]["provider_id"] != "file" && stream["source"]["provider_id"] != provider {
        return Err("Execution stream provider and OHLCV file formats differ".into());
    }
    stream["source"]["provider_id"] = json!(provider);
    data["provider"] = json!(provider);
    Ok(())
}

fn input_path(submission: &Submission, value: &Value) -> Result<PathBuf, String> {
    let path = Path::new(
        value
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or("Missing file input path")?,
    );
    let repo_path = submission.repo_root.join(path);
    if path.is_absolute() || repo_path.exists() {
        return Ok(repo_path);
    }
    Ok(submission
        .config_path
        .parent()
        .ok_or("Missing config directory")?
        .join(path))
}

pub(super) fn plan(submission: &Submission, request: &Value) -> Result<Value, String> {
    let requirements = &request["data_requirements"];
    let options = &requirements["provider_config"];
    let clock = &requirements["bar_time"];
    let session = &clock["session_model"];
    let stream_id = &request["strategy"]["stream_binding"]["execution_stream_id"];
    let stream = clock["streams"]
        .as_array()
        .ok_or("Missing execution stream")?
        .iter()
        .find(|stream| stream["stream_id"] == *stream_id)
        .ok_or("Missing bound execution stream")?;
    let calendar = session["calendar_id"]
        .as_str()
        .ok_or("Missing execution calendar")?;
    let mut authority = options["session_window_authority"].clone();
    if authority["calendar_id"] != calendar {
        return Err("File execution requires a matching session window authority".into());
    }
    authority["table_path"] = json!(input_path(submission, &authority["table_path"])?);
    let mut fields = Map::new();
    let mut provider = None;
    for field in OHLCV {
        let value = &options[field];
        let path = input_path(submission, file_path(value))?;
        let format = format(&path)?;
        if provider
            .replace(format)
            .is_some_and(|previous| previous != format)
        {
            return Err("Mixed file formats require the worker".into());
        }
        fields.insert(field.into(), json!({"path":path,"format":format,
            "time_column":value["time_column"].as_str().filter(|s| !s.is_empty()).unwrap_or("Time")}));
    }
    let provider = provider.unwrap();
    if requirements["provider"] != "file" && requirements["provider"] != provider {
        return Err("Primary provider and OHLCV file formats differ".into());
    }
    if stream["source"]["provider_id"] != provider && stream["source"]["provider_id"] != "file" {
        return Err("Execution stream provider and OHLCV file formats differ".into());
    }
    if !requirements["request_coverage"].is_null() {
        return Err("Explicit request coverage requires the worker".into());
    }
    let connector = format!("{provider}_rust_v1");
    let mut manifest: Value = serde_json::from_str(TEMPLATE).map_err(super::publication::error)?;
    let columns = &stream["timestamp_semantics"];
    let bar = &stream["bar_spec"];
    manifest["execution_stream"] = json!({
        "stream_id":stream_id,"role":"execution","symbols":requirements["symbols"],
        "provider_id":provider,"connector_id":connector,"calendar_id":calendar,
        "timezone":session["timezone"],"session_scope":session["session_scope"],
        "price_basis":clock["price_model"]["price_basis"],
        "bar_spec":{"aggregation":bar["aggregation"],"step":bar["step"],"unit":bar["unit"],
            "price_type":bar["price_type"],"partial_final_bar_policy":"omit"},
        "timestamp_semantics":{"timestamp_convention":columns["timestamp_convention"],
            "interval_boundary":columns["interval_boundary"],"availability_policy":columns["availability_policy"]},
        "table":"execution_rows","session_window_table":calendar
    });
    manifest["reference_streams"] = json!([]);
    manifest["calendars"] = json!({calendar:{
        "calendar_id":calendar,"timezone":session["timezone"],"rules_version":authority["rules_version"],
        "logical_rows_hash":authority["logical_rows_hash"],"session_window_table":calendar
    }});
    let calendar_table = format!("session_windows.{calendar}");
    let calendar_file = format!("session_windows_{}.parquet", calendar.to_ascii_lowercase());
    let mut table = manifest["tables"]["session_windows"]["XNYS"].clone();
    table["table_id"] = json!(calendar_table);
    table["path"] = json!(calendar_file);
    manifest["tables"]["session_windows"] = json!({calendar:table});
    manifest["tables"]["execution_rows"]["path"] = json!("execution_rows.parquet");
    manifest["tables"]["reference_rows"] = json!({});
    manifest["tables"]["eligibility_mapping"] = Value::Null;
    manifest["mapping_derivation_policy"]["destination_calendar_id"] = json!(calendar);
    let zero = "0".repeat(64);
    manifest["lineage"] = json!({"finalized":true,"execution":{"source_hash":zero,
        "connector_id":connector,"availability_model":"direct_provider_bar"},"references":{},
        "source_units":{
            "execution_rows":[{"kind":"source_page","unit_id":"execution_rows","ordinal":1,"logical_rows_hash":zero}],
            calendar_table:[{"kind":"file_chunk","unit_id":calendar_file,"ordinal":1,"logical_rows_hash":zero}]
        }
    });
    Ok(json!({
        "schema_version":"desktop_market_data_ingress.v1","run_id":submission.run_id,"module":"autorunner",
        "draft_manifest":manifest,"session_window_authority":authority,"batch_rows":8192,
        "source":{"provider":provider,"request":{
            "schema_version":format!("{provider}_market_data_ingress_request.v1"),
            "mode":"wide_ohlcv","source_identity":{"source_id":stream_id,"provider_id":provider,"connector_id":connector},
            "field_paths":fields,"max_decoded_batch_bytes":64 * 1024 * 1024,
            "cancellation":{"token_id":submission.run_id,"checkpoint":"between_batches"}
        }}
    }))
}
