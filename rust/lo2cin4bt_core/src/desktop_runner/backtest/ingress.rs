use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{RecordBatch, StringArray, TimestampNanosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, NaiveDate, Utc};
use parquet::arrow::ArrowWriter;
use serde_json::{json, Map, Value};

use super::Submission;
use crate::static_exchange_calendars::{
    static_calendar_metadata, static_sessions_in_range, StaticCalendarId,
};

const TEMPLATE: &str = include_str!(
    "../../../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);

const OHLCV: [&str; 5] = ["open", "high", "low", "close", "volume"];

#[path = "adjusted_daily.rs"]
mod adjusted_daily;

pub(super) fn binance_benchmark(request: &Value) -> Option<&Value> {
    if !super::binance_perpetual(request) {
        return None;
    }
    let data = &request["data_requirements"];
    let [feature] = data["external_features"].as_array()?.as_slice() else {
        return None;
    };
    let benchmark = &data["benchmark"];
    if data["provider_config"]["external_features"]
        .as_array()
        .is_some_and(|features| !features.is_empty())
        || feature["source"]["provider_id"] != "binance"
        || feature["source"]["symbol"].as_str()?
            != benchmark["symbol"]
                .as_str()
                .or_else(|| benchmark.as_str())?
    {
        return None;
    }
    Some(feature)
}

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

// Bind each generic input to one workspace key before hashing the request.
// Legacy absolute paths are accepted only below the active workspace. Bare
// sibling names are supported, but an ambiguous pair must never change meaning.
pub(in crate::desktop_runner) fn normalize_inputs(repo:&Path, config:&Path, raw:&mut Value) -> Result<(),String> {
    // A pinned run reads only committed market inputs. Do not probe old
    // CSV/Parquet paths (which may no longer exist after relocation).
    if raw["data"].get("sealed_bundle_reuse").is_some() {
        return Ok(());
    }
    if !matches!(raw["data"]["provider"].as_str().or_else(||raw["data"]["source"].as_str()),Some("csv"|"parquet"|"file")) {
        return Ok(());
    }
    let repo=repo.canonicalize().map_err(super::publication::error)?;
    let config=repo.join(config).canonicalize().map_err(super::publication::error)?;
    let normalize=|field:&mut Value| -> Result<(),String> {
        let text=field.as_str().ok_or("Expected file input path")?.trim();
        let key = if Path::new(text).is_absolute() {
            let path=Path::new(text).canonicalize().map_err(super::publication::error)?;
            super::super::selected_replay::relative(&repo,&path)?
        } else {
            let key=text.replace('\\',"/");
            if !crate::saved_result_path::relative_path(&key) {return Err("Unsafe input path".into());}
            let sibling=config.parent().ok_or("Missing config parent")?.join(&key);
            let primary=repo.join(&key);
            if sibling!=primary && !key.starts_with("workspace/") && sibling.try_exists().map_err(super::publication::error)? {
                if primary.try_exists().map_err(super::publication::error)? { return Err("Ambiguous relative input path".into()); }
                super::super::selected_replay::relative(&repo,&sibling)?
            } else { key }
        };
        if !crate::saved_result_path::relative_path(&key) {return Err("Unsafe input path".into());}
        *field=json!(key);
        Ok(())
    };
    let data=&mut raw["data"];
    for name in OHLCV {
        if let Some(value)=data.get_mut(name) {
            if value.is_string() { normalize(value)?; } else { normalize(&mut value["path"])?; }
        }
    }
    if let Some(path)=data.pointer_mut("/session_window_authority/table_path") {normalize(path)?;}
    Ok(())
}

fn input_path(submission: &Submission, value: &Value) -> Result<PathBuf, String> {
    let key=value.as_str().filter(|s|crate::saved_result_path::relative_path(s)).ok_or("Unsafe file input path")?;
    super::super::selected_replay::fenced(&submission.repo_root,Path::new(key))
}

pub(in crate::desktop_runner) enum Plan {
    Reuse(crate::preflight::SealedBundleReuse),
    Provider {
        payload: Value,
        session_table: Option<RecordBatch>,
        reference_calendars: Vec<(Value, RecordBatch)>,
    },
}

impl Plan {
    pub(in crate::desktop_runner) fn acquire(
        self,
        snapshot: &Path,
        module: &str,
        candidates: &mut [Value],
        canceled: &dyn Fn() -> bool,
        progress: &dyn Fn(Value),
        provider: &super::IngressRunner<'_>,
    ) -> Result<Value, String> {
        if let Self::Reuse(pin) = self {
            progress(json!({"step":"market_data_seal","message":"Verifying sealed market data offline"}));
            return super::super::market_data_ingress::reuse(&pin, snapshot, module, candidates, canceled)
                .map_err(|e| format!("data.sealed_bundle_reuse (source_run_id={}): {e}", pin.source_run_id));
        }
        let mut ingress = self.materialize(snapshot)?;
        ingress["module"] = json!(module);
        let calendars: Vec<_> = ingress["reference_calendar_authorities"]
            .as_array().into_iter().flatten()
            .map(|authority| authority["table_path"].as_str().map(PathBuf::from).ok_or("Missing calendar path"))
            .collect::<Result<_, _>>()?;
        let sealed = provider(ingress, canceled, progress)?;
        for path in calendars {
            std::fs::remove_file(path).map_err(super::publication::error)?;
        }
        let temporary_calendar = snapshot.join("ingress_session_windows.parquet");
        if temporary_calendar.is_file() {
            std::fs::remove_file(temporary_calendar).map_err(super::publication::error)?;
        }
        Ok(sealed)
    }

    pub(in crate::desktop_runner) fn materialize(
        self,
        snapshot: &Path,
    ) -> Result<Value, String> {
        let Self::Provider { mut payload, session_table, reference_calendars } = self else {
            return Err("data.sealed_bundle_reuse forbids separate provider ingress".into());
        };
        if let Some(spec) = payload.as_object_mut().unwrap().remove("adjusted_daily") {
            adjusted_daily::materialize(&mut payload, &spec, snapshot)?;
        }
        if let Some(batch) = session_table {
            let path = snapshot.join("ingress_session_windows.parquet");
            write_session_table(&path, &batch)?;
            payload["session_window_authority"]["table_path"] = json!(path);
        }
        let mut authorities = Vec::new();
        for (index, (mut authority, batch)) in reference_calendars.into_iter().enumerate() {
            let path = snapshot.join(format!("ingress_reference_calendar_{index}.parquet"));
            write_session_table(&path, &batch)?;
            authority["table_path"] = json!(path);
            authorities.push(authority);
        }
        payload["reference_calendar_authorities"] = json!(authorities);
        payload["output_dir"] = json!(snapshot.join("market_data_bundle"));
        Ok(payload)
    }
}

fn write_session_table(path: &Path, batch: &RecordBatch) -> Result<(), String> {
    use super::publication::error;
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create_new(path).map_err(error)?,
        batch.schema(),
        None,
    )
    .map_err(error)?;
    writer.write(batch).map_err(error)?;
    writer.close().map_err(error)?;
    Ok(())
}

fn sidecar(manifest: &mut Value, table_id: &str, role: &str, kind: &str) -> Result<(), String> {
    let fields = crate::market_data_kernel::table_behavior_fields(role)
        .ok_or("Missing native sidecar field contract")?;
    let ordered_fields: Vec<_> = fields
        .iter()
        .map(|(name, arrow_type, nullable, semantic_role)| {
            let nullable = *nullable || role == "stock_basis_action_evidence_v2"
                && matches!(*name, "adj_close" | "dividends" | "stock_splits");
            json!({"name":name,"arrow_type":arrow_type,"nullable":nullable,"semantic_role":semantic_role})
        })
        .collect();
    let path = format!("{role}.parquet");
    let zero = "0".repeat(64);
    manifest["tables"][table_id] = json!({"table_id":table_id,"role":role,"transport":"parquet",
        "path":path,"row_count":0,"ordered_fields":ordered_fields,
        "logical_rows_hash_algorithm":"arrow-logical-row-sha256.v1","logical_rows_hash":zero});
    manifest["lineage"]["source_units"][table_id] =
        json!([{"kind":kind,"unit_id":path,"ordinal":1,"logical_rows_hash":zero}]);
    Ok(())
}

pub(in crate::desktop_runner) fn plan(
    submission: &Submission,
    request: &Value,
) -> Result<Plan, String> {
    let requirements = &request["data_requirements"];
    let options = &requirements["provider_config"];
    if let Some(pin) = crate::preflight::SealedBundleReuse::parse(options)
        .map_err(|e| format!("{}: {}", e.field_path, e.message))?
    {
        return Ok(Plan::Reuse(pin));
    }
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
    let provider = requirements["provider"]
        .as_str()
        .ok_or("Missing provider")?;
    if stream["source"]["provider_id"] != provider {
        return Err("Execution stream provider differs from the primary provider".into());
    }
    if !requirements["request_coverage"].is_null() {
        return Err("Explicit request coverage is unsupported by desktop ingress.".into());
    }
    let connector = crate::provider_authority::active().connectors.get(provider)
        .ok_or("Missing native connector")?.connector_id.clone();
    let local = matches!(provider, "csv" | "parquet");
    let cash = &request["simulation"]["cash_quantity_capability"];
    let daily = options.get("daily_inputs");
    if daily.is_some() && options.get("adjusted_daily").is_some() {return Err("choose one daily reader".into())}
    let adjusted = options.get("adjusted_daily").or(daily);
    let window = (!local || adjusted.is_some()).then(|| provider_window(request)).transpose()?;
    let source = if adjusted.is_some() {
        if provider!="csv" || request["simulation"]["account"]["balance_mode"]!="portfolio_weights_v1"
            || !authority.is_null() || stream["bar_spec"]["unit"]!="day" || stream["bar_spec"]["step"]!=1
            || OHLCV.iter().any(|key| options.get(*key).is_some())
        {return Err("data.adjusted_daily requires portfolio_weights_v1 and daily CSV without separate OHLCV or calendar files".into());}
        json!({"provider":"csv","request":{"schema_version":"csv_market_data_ingress_request.v1",
            "mode":"wide_ohlcv","source_identity":{"source_id":stream_id,"provider_id":"csv","connector_id":connector},
            "field_paths":{},"max_decoded_batch_bytes":64*1024*1024,
            "cancellation":{"token_id":submission.run_id,"checkpoint":"between_batches"}}})
    } else if local {
        file_source(submission, options, stream_id, provider, &connector)?
    } else {
        network_source(
            submission,
            requirements,
            stream,
            &connector,
            window.ok_or("Missing network window")?,
        )?
    };
    let mut manifest: Value = serde_json::from_str(TEMPLATE).map_err(super::publication::error)?;
    let reference_template =
        manifest["tables"]["reference_rows"]["reference_market_direction"].clone();
    let mut eligibility = manifest["tables"]["eligibility_mapping"].clone();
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
    let session_table = if authority.is_null() && (!local || adjusted.is_some()) {
        if requirements["calendar"].is_object()
            || (adjusted.is_none() && !requirements["calendar_overrides"].is_null())
            || !requirements["asset_calendars"].is_null()
        {
            return Err("Native ingress requires the registered calendar".into());
        }
        let ProviderWindow { fetch_start, mut end, .. } = window.ok_or("Missing static calendar window")?;
        // Verify all required sessions, including any validation-only basis tail.
        if let Some(date) = cash["stock_price_basis_policy"]["basis_asof_date"].as_str() {
            end = crate::strategy_compiler::instant(date).map_err(super::publication::error)?
                .checked_add_days(chrono::Days::new(1)).ok_or("Invalid basis_asof_date")?;
        }
        let (evidence, batch) = static_authority(
            session,
            &table["ordered_fields"],
            super::binance_perpetual(request),
            date_range(fetch_start, end)?,
        )?;
        authority = evidence;
        manifest["calendars"][calendar]["rules_version"] = authority["rules_version"].clone();
        manifest["calendars"][calendar]["logical_rows_hash"] =
            authority["logical_rows_hash"].clone();
        Some(batch)
    } else {
        if authority["calendar_id"] != calendar {
            return Err("Execution requires a matching session window authority".into());
        }
        authority["table_path"] = json!(input_path(submission, &authority["table_path"])?);
        None
    };
    table["table_id"] = json!(calendar_table);
    table["path"] = json!(calendar_file);
    manifest["tables"]["session_windows"] = json!({calendar:table});
    manifest["tables"]["execution_rows"]["path"] = json!("execution_rows.parquet");
    manifest["tables"]["reference_rows"] = json!({});
    manifest["tables"]["eligibility_mapping"] = Value::Null;
    manifest["mapping_derivation_policy"]["destination_calendar_id"] = json!(calendar);
    if requirements["external_features"].as_array().is_some_and(|features|
        features.iter().any(|f| f["alignment"]["policy_version"]=="asof_available.v1")) {
        manifest["mapping_derivation_policy"]["policy_id"]=json!("cross_market_session_eligibility.v2");
        manifest["mapping_derivation_policy"]["session_relation"]=json!("latest_available_at_destination_cutoff");
    }
    let zero = "0".repeat(64);
    manifest["lineage"] = json!({"finalized":true,"execution":{"source_hash":zero,
        "connector_id":connector,"availability_model":"direct_provider_bar"},"references":{},
        "source_units":{
            "execution_rows":[{"kind":"source_page","unit_id":"execution_rows","ordinal":1,"logical_rows_hash":zero}],
            calendar_table:[{"kind":"file_chunk","unit_id":calendar_file,"ordinal":1,"logical_rows_hash":zero}]
        }
    });
    if super::binance_perpetual(request) {
        let settings = &options["provider_options"];
        manifest["execution_stream"]["market_type"] = settings["market_type"].clone();
        manifest["execution_stream"]["archived_contract_spec_sha256"] =
            settings["archived_contract_spec_sha256"].clone();
    }
    let mut reference_calendars = Vec::new();
    let mut reference_streams = Vec::new();
    for feature in requirements["external_features"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let id = feature["feature_id"]
            .as_str()
            .ok_or("Missing reference feature identity")?;
        let reference_calendar = feature["calendar_id"]
            .as_str()
            .ok_or("Missing reference calendar")?;
        if reference_calendar != calendar && manifest["calendars"][reference_calendar].is_null() {
            let range = &feature["source"]["window"];
            let (reference_start, reference_end) = date_range(
                provider_date(range, "start")?,
                provider_date(range, "end_exclusive")?,
            )?;
            let mut table = manifest["tables"]["session_windows"][calendar].clone();
            let (authority, batch) = static_authority(
                feature,
                &table["ordered_fields"],
                false,
                (reference_start, reference_end),
            )?;
            let table_id = format!("session_windows.{reference_calendar}");
            let path = format!(
                "session_windows_{}.parquet",
                reference_calendar.to_ascii_lowercase()
            );
            table["table_id"] = json!(table_id);
            table["path"] = json!(path);
            manifest["tables"]["session_windows"][reference_calendar] = table;
            manifest["calendars"][reference_calendar] = json!({
                "calendar_id":reference_calendar,"timezone":feature["timezone"],
                "rules_version":authority["rules_version"],"logical_rows_hash":authority["logical_rows_hash"],
                "session_window_table":reference_calendar
            });
            manifest["lineage"]["source_units"][&table_id] =
                json!([{"kind":"file_chunk","unit_id":path,"ordinal":1,"logical_rows_hash":zero}]);
            reference_calendars.push((authority, batch));
        }
        let mut identity = feature.clone();
        identity["availability"]
            .as_object_mut()
            .unwrap()
            .remove("display_value");
        let availability = &identity["availability"];
        let availability_model = ["model", "lag", "identity_component"]
            .map(|key| availability[key].as_str().unwrap())
            .join(":");
        let (reference_source, reference_connector) = if feature["source"]["kind"] == "local_file" {
            let relative = super::super::market_data_ingress::dataset_path(
                feature["source"]["path"].as_str().ok_or("Missing CSV path")?)?;
            let file = super::super::selected_replay::fenced(&submission.repo_root, relative)?;
            if !file.is_file() { return Err(format!("Missing reference CSV for {id}")); }
            (feature["source"].clone(), crate::provider_authority::active().connectors["csv"].connector_id.as_str())
        } else {
            (json!({"kind":"provider_bars","provider_id":provider,"symbol":feature["source"]["symbol"]}),connector.as_str())
        };
        reference_streams.push(json!({
            "feature_id":id,"feature_identity":identity,"source":reference_source,
            "connector_id":reference_connector,"availability_identity":availability,"calendar_id":reference_calendar,"timezone":feature["timezone"],
            "bar_spec":feature["bar_spec"],"event_time_field":"event_timestamp","available_time_field":"available_timestamp",
            "source_row_id_field":"source_row_id","table":id,"session_window_table":reference_calendar
        }));
        let table_id = format!("reference_rows.{id}");
        let mut table = reference_template.clone();
        table["table_id"] = json!(table_id);
        table["path"] = json!(format!("reference_rows_{id}.parquet"));
        table["row_count"] = json!(0);
        eligibility["path"] = json!("eligibility_mapping.parquet");
        eligibility["row_count"] = json!(0);
        manifest["tables"]["reference_rows"][id] = table;
        manifest["tables"]["eligibility_mapping"] = eligibility.clone();
        manifest["lineage"]["references"][id] = json!({"source_hash":zero,"connector_id":reference_connector,"availability_model":availability_model});
        manifest["lineage"]["source_units"][&table_id] =
            json!([{"kind":"source_page","unit_id":table_id,"ordinal":1,"logical_rows_hash":zero}]);
        manifest["lineage"]["source_units"]["eligibility_mapping"] = json!([{"kind":"derived_table","unit_id":manifest["mapping_derivation_policy"]["policy_id"],"ordinal":1,"logical_rows_hash":zero}]);
    }
    manifest["reference_streams"] = json!(reference_streams);
    if cash.is_object() {
        let role = if provider == "yfinance" {
            "cash_execution_evidence_v3"
        } else {
            "cash_execution_evidence_v2"
        };
        sidecar(&mut manifest, "cash_execution_evidence", role, "file_chunk")?;
        if cash["stock_price_basis_policy"].is_object() {
            sidecar(
                &mut manifest,
                "stock_basis_action_evidence",
                "stock_basis_action_evidence_v2",
                "file_chunk",
            )?;
        }
    }
    let mut payload = json!({
            "schema_version":"desktop_market_data_ingress.v1","run_id":submission.run_id,"module":"autorunner",
            "dataset_root":submission.repo_root,
            "draft_manifest":manifest,"session_window_authority":authority,"batch_rows":8192,
            "source":source,
            "cash":cash.as_object().map(|_| json!({"capability":cash,"instrument_terms":request["simulation"]["instrument_terms"],
                "score_end":request["workflow"]["window"]["end"]}))
        });
    if let Some(spec)=adjusted {
        payload["adjusted_daily"]=json!({"spec":spec, "symbols":requirements["symbols"],
          "start":requirements["start_date"],"end":requirements["end_date"],"calendar":calendar,
          "daily_inputs":daily.is_some()});
    }
    Ok(Plan::Provider {
        payload,
        session_table,
        reference_calendars,
    })
}

fn static_authority(
    session: &Value,
    fields: &Value,
    perpetual: bool,
    (start, end_inclusive): (NaiveDate, NaiveDate),
) -> Result<(Value, RecordBatch), String> {
    let error = super::publication::error;
    let id =
        StaticCalendarId::parse_strict(session["calendar_id"].as_str().ok_or("Missing calendar")?)
            .map_err(error)?;
    let metadata = static_calendar_metadata(id);
    if session["timezone"] != metadata.timezone {
        return Err("Execution timezone differs from the registered calendar".into());
    }
    let windows = static_sessions_in_range(id, start, end_inclusive).map_err(error)?;
    if windows.is_empty() || windows.len() > 40_000 {
        return Err("Execution calendar is empty or exceeds the native session budget".into());
    }
    let timestamp = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    let schema = Arc::new(Schema::new(vec![
        Field::new("calendar_id", DataType::Utf8, false),
        Field::new("session_label", DataType::Utf8, false),
        Field::new("open_timestamp", timestamp.clone(), false),
        Field::new("close_timestamp", timestamp, false),
        Field::new("session_kind", DataType::Utf8, false),
    ]));
    let timestamps = |close| {
        let values = windows
            .iter()
            .map(|window| {
                if close {
                    window.close_utc
                } else {
                    window.open_utc
                }
                .timestamp_nanos_opt()
                .ok_or("Calendar timestamp exceeds nanosecond bounds")
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok::<_, String>(TimestampNanosecondArray::from(values).with_timezone("UTC"))
    };
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![
                metadata.calendar_id.as_str();
                windows.len()
            ])),
            Arc::new(StringArray::from_iter_values(
                windows.iter().map(|window| &window.session_label),
            )),
            Arc::new(timestamps(false)?),
            Arc::new(timestamps(true)?),
            Arc::new(StringArray::from(vec![
                if metadata.calendar_id == "CRYPTO_24_7" {
                    "24x7"
                } else {
                    "regular"
                };
                windows.len()
            ])),
        ],
    )
    .map_err(super::publication::error)?;
    let fields = serde_json::from_value(fields.clone()).map_err(super::publication::error)?;
    let hash = crate::market_data_logical_hash::logical_record_batch_hash(&batch, fields)?;
    Ok((
        json!({"calendar_id":metadata.calendar_id,"rules_version":if perpetual { "runtime-v1" } else { &metadata.source_rules_version },
        "logical_rows_hash":hash}),
        batch,
    ))
}

fn provider_date(requirements: &Value, key: &str) -> Result<chrono::DateTime<chrono::Utc>, String> {
    let value = requirements[key]
        .as_str()
        .ok_or("Missing provider request window")?;
    crate::strategy_compiler::instant(value).map_err(super::publication::error)
}

#[derive(Clone, Copy)]
pub(in crate::desktop_runner) struct ProviderWindow {
    pub fetch_start: DateTime<Utc>,
    pub requested_start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

pub(in crate::desktop_runner) fn provider_window(request: &Value) -> Result<ProviderWindow, String> {
    let requirements = &request["data_requirements"];
    let mut start = provider_date(requirements, "start_date")?;
    let mut end = provider_date(requirements, "end_date")?;
    let cash = &request["simulation"]["cash_quantity_capability"];
    let window = &request["workflow"]["window"];
    if cash["stock_price_basis_policy"]["basis_asof_policy"] == "historical_cutoff"
        && !window.is_null()
    {
        start = provider_date(window, "history_start")?;
        end = provider_date(window, "end")?.checked_add_days(chrono::Days::new(1))
            .ok_or("Invalid score_end")?;
    }
    let mut requested_start = start;
    if matches!(
        cash["execution_timing"]["reference_policy"].as_str(),
        Some("previous_completed_close" | "decision_completed_close")
    ) {
        let history = request["strategy"]["decision_plan"]["computed_fields"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|field| {
                field["op"] == "indicator.calendar_return" && field["sampling"] == "month_end"
            })
            .map(|field| {
                field["start_lag"]
                    .as_u64()
                    .and_then(|lag| u32::try_from(lag).ok())
                    .ok_or("Calendar return requires a resolved month lag")
            })
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .max();
        start = if let Some(months) = history {
            use chrono::Datelike;
            start
                .with_day(1)
                .and_then(|date| date.checked_sub_months(chrono::Months::new(months)))
        } else {
            start.checked_sub_days(chrono::Days::new(8))
        }
        .ok_or("Cash price history exceeds the supported date range")?;
        // Only the extra Yahoo reference-close probe is optional. Declared
        // history and month-end lookbacks keep their existing coverage rules.
        if history.is_some() || requirements["provider"] != "yfinance" {
            requested_start = start;
        }
    }
    Ok(ProviderWindow { fetch_start: start, requested_start, end })
}

fn date_range(start: DateTime<Utc>, end: DateTime<Utc>) -> Result<(NaiveDate, NaiveDate), String> {
    if start >= end {
        return Err("Invalid provider window".into());
    }
    let last = end
        .checked_sub_signed(chrono::Duration::nanoseconds(1))
        .ok_or("Provider end overflow")?;
    Ok((start.date_naive(), last.date_naive()))
}

fn file_source(
    submission: &Submission,
    options: &Value,
    stream_id: &Value,
    provider: &str,
    connector: &str,
) -> Result<Value, String> {
    let mut fields = Map::new();
    for field in OHLCV {
        let value = &options[field];
        let path = input_path(submission, file_path(value))?;
        if format(&path)? != provider {
            return Err("Primary provider and OHLCV file formats differ".into());
        }
        fields.insert(field.into(), json!({"path":path,"format":provider,
            "time_column":value["time_column"].as_str().filter(|s| !s.is_empty()).unwrap_or("Time")}));
    }
    Ok(json!({"provider":provider,"request":{
        "schema_version":format!("{provider}_market_data_ingress_request.v1"),
        "mode":"wide_ohlcv","source_identity":{"source_id":stream_id,"provider_id":provider,"connector_id":connector},
        "field_paths":fields,"max_decoded_batch_bytes":64 * 1024 * 1024,
        "cancellation":{"token_id":submission.run_id,"checkpoint":"between_batches"}
    }}))
}

fn network_source(
    submission: &Submission,
    requirements: &Value,
    stream: &Value,
    connector: &str,
    ProviderWindow { fetch_start, requested_start, end }: ProviderWindow,
) -> Result<Value, String> {
    let provider = requirements["provider"]
        .as_str()
        .ok_or("Missing provider")?;
    let settings = &requirements["provider_config"]["provider_options"];
    let date =
        |instant: DateTime<Utc>| instant.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true);
    let start = date(fetch_start);
    let end = date(end);
    if matches!(provider, "futu" | "ibkr") {
        let config = &requirements["provider_config"];
        let mut options = serde_json::Map::new();
        let fields: &[&str] = if provider == "futu" {
            &["host", "port", "market", "symbol_map", "adjustment_policy"]
        } else {
            &["host", "port", "client_id", "exchange", "currency", "primary_exchange",
                "primaryExch", "sec_type", "secType", "use_rth", "what_to_show", "adjustment_policy"]
        };
        for key in fields {
            if let Some(value) = config.get(*key) {
                options.insert((*key).into(), value.clone());
            }
        }
        if let Some(settings) = settings.as_object() {
            options.extend(settings.clone());
        } else if !settings.is_null() {
            return Err("Broker provider_options must be an object".into());
        }
        return Ok(json!({"provider":provider,"start":start,"end_exclusive":end,"options":options}));
    }
    let market = settings["market_type"].as_str().unwrap_or("spot");
    let perpetual = provider == "binance" && market == "usdt_perpetual";
    if settings.as_object().is_some_and(|settings| {
        settings.iter().any(|(key, value)| {
            provider != "binance"
                || match key.as_str() {
                    "market_type" => value != "spot" && !perpetual,
                    "account_inputs" | "archived_contract_spec_sha256" => !perpetual,
                    _ => true,
                }
        })
    }) || !stream["source"]["market_type"].is_null() && stream["source"]["market_type"] != market
    {
        return Err("Network options require unsupported provider evidence".into());
    }
    let spec = &stream["bar_spec"];
    let step = spec["step"]
        .as_u64()
        .filter(|step| *step > 0)
        .ok_or("Missing bar step")?;
    let unit = spec["unit"].as_str().ok_or("Missing bar unit")?;
    if provider == "yfinance" {
        if unit != "day" || step != 1 {
            return Err("Yahoo Finance desktop ingress requires daily bars".into());
        }
        return Ok(
            json!({"provider":provider,"start":start,"requested_start":date(requested_start),"end_exclusive":end,
            "source_identity":stream["stream_id"],"max_attempts":3,
            "common_available":requirements["start_policy"] == "common_available"}),
        );
    }
    let (suffix, seconds) = match unit {
        "second" => ("s", 1),
        "minute" => ("m", 60),
        "hour" => ("h", 3600),
        "day" => ("d", 86400),
        _ => return Err("Unsupported exchange bar unit".into()),
    };
    let mut request = json!({"schema_version":format!("{provider}_market_data_ingress_request.v1"),
        "provider_id":provider,"connector_id":connector,"source_identity":stream["stream_id"],
        "start":start,"end":end,"max_live_bytes":64 * 1024 * 1024,"max_attempts":3,
        "cancellation":{"token_id":submission.run_id,"checkpoint":"between_batches"}});
    if provider == "binance" {
        request["interval"] = json!(format!("{step}{suffix}"));
        if perpetual {
            let config: crate::perpetual_account_data::AccountInputConfig =
                serde_json::from_value(settings["account_inputs"].clone())
                    .map_err(super::publication::error)?;
            config.interval_ms()?;
            request["account_inputs"] = settings["account_inputs"].clone();
            request["archived_contract_spec_sha256"] =
                settings["archived_contract_spec_sha256"].clone();
        }
    } else {
        request["granularity_seconds"] =
            json!(step.checked_mul(seconds).ok_or("Bar step overflow")?);
    }
    Ok(json!({"provider":provider,"request":request}))
}
