//! Run native provider ingress and publish a verified bundle with its app evidence.

use std::fs::{self, File};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use parquet::arrow::ArrowWriter;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::csv_market_data_ingress::{
    run_csv_market_data_ingress_with_checkpoint, CsvMarketDataIngressInput,
};
use crate::engine_request::BarPriceBasisV1;
use crate::engine_service::{
    run_binance_market_data_ingress_service, run_coinbase_market_data_ingress_service,
};
use crate::file_market_data_ingress::{
    execution_record_batch, execution_schema, CanonicalExecutionRow,
};
use crate::market_data_kernel::{
    read_verified_session_window_authority, replay_market_data_bundle_v3_with_cancellation,
    seal_market_data_bundle_v3_with_cancellation, ExecutionTimeResolver, MarketDataBundleV3,
    MarketDataBundleV3ReplayInput, MarketDataBundleV3SealInput, SessionWindowAuthorityInput,
};
use crate::parquet_market_data_ingress::{
    run_parquet_market_data_ingress_with_checkpoint, ParquetMarketDataIngressInput,
};
use crate::yahoo_market_data_ingress::{
    decode_yahoo_chart_payload, fetch_with_retry, validate_yahoo_symbol, YahooChartTransport,
    YahooChartWindow, YahooNullBarPolicy, YahooReqwestTransport, YAHOO_CONNECTOR_ID,
};

/// The compiler supplies the draft manifest and the independent calendar authority.
/// Provider-specific options retain the native connector's existing wire contract.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IngressPlan {
    schema_version: String,
    run_id: String,
    module: String,
    output_dir: PathBuf,
    draft_manifest: MarketDataBundleV3,
    session_window_authority: SessionWindowAuthorityInput,
    source: Source,
    batch_rows: usize,
}

#[derive(Deserialize)]
#[serde(tag = "provider", rename_all = "snake_case", deny_unknown_fields)]
enum Source {
    Csv {
        request: Value,
    },
    Parquet {
        request: Value,
    },
    Binance {
        request: Value,
    },
    Coinbase {
        request: Value,
    },
    #[serde(alias = "yfinance")]
    Yahoo {
        start: String,
        end_exclusive: String,
        source_identity: String,
        max_attempts: usize,
    },
}

impl Source {
    fn identity(&self) -> (&'static str, &'static str) {
        match self {
            Self::Csv { .. } => ("csv", "csv_rust_v1"),
            Self::Parquet { .. } => ("parquet", "parquet_rust_v1"),
            Self::Binance { .. } => ("binance", "binance_rust_v1"),
            Self::Coinbase { .. } => ("coinbase", "coinbase_rust_v1"),
            Self::Yahoo { .. } => ("yfinance", YAHOO_CONNECTOR_ID),
        }
    }
}

fn err(error: impl std::fmt::Display) -> String {
    error.to_string()
}

fn check_cancel(canceled: &dyn Fn() -> bool) -> Result<(), String> {
    if canceled() {
        Err("Market data ingress canceled".into())
    } else {
        Ok(())
    }
}

fn plan_path(root: &Path, relative: &str) -> Result<PathBuf, String> {
    let path = Path::new(relative);
    if relative.is_empty()
        || relative.contains(':')
        || !path
            .components()
            .all(|component| matches!(component, std::path::Component::Normal(_)))
    {
        return Err("Invalid compiled market data table path".into());
    }
    let path = root.join(path);
    fs::create_dir_all(path.parent().ok_or("Market data table has no parent")?).map_err(err)?;
    Ok(path)
}

pub(crate) fn run(
    payload: Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, String> {
    let plan = serde_json::from_value(payload).map_err(err)?;
    execute(plan, canceled, progress, |input| {
        let mut transport = YahooReqwestTransport::new().map_err(err)?;
        yahoo_execution(input, &mut transport, true)
    })
}

#[cfg(test)]
pub(super) fn run_with_yahoo_transport(
    payload: Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
    transport: &mut impl YahooChartTransport,
) -> Result<Value, String> {
    execute(serde_json::from_value(payload).map_err(err)?, canceled, progress, |input| {
        yahoo_execution(input, transport, false)
    })
}

struct YahooExecution<'a> {
    stream: &'a crate::market_data_kernel::ExecutionStream,
    resolver: &'a ExecutionTimeResolver,
    sessions: &'a std::collections::BTreeMap<String, (i64, i64)>,
    window: YahooChartWindow,
    source_identity: &'a str,
    max_attempts: usize,
    batch_rows: usize,
    output: &'a Path,
    canceled: &'a dyn Fn() -> bool,
}

fn yahoo_execution(
    input: YahooExecution<'_>,
    transport: &mut impl YahooChartTransport,
    sleep_enabled: bool,
) -> Result<Value, String> {
    let stream = input.stream;
    if stream.bar_spec.unit != "day"
        || stream.bar_spec.step != 1
        || input.window.start >= input.window.end_exclusive
        || input.source_identity.trim().is_empty()
        || !(1..=crate::yahoo_market_data_ingress::YAHOO_MAX_ATTEMPTS).contains(&input.max_attempts)
    {
        return Err(
            "Yahoo Finance requires a daily execution stream and a nonempty request window".into(),
        );
    }
    let properties = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(input.batch_rows))
        .build();
    let mut writer = ArrowWriter::try_new(
        File::create_new(input.output).map_err(err)?,
        execution_schema(),
        Some(properties),
    )
    .map_err(err)?;
    let mut total = 0;
    let mut source_hashes = Vec::new();
    let start = input
        .window
        .start
        .timestamp_nanos_opt()
        .ok_or("Yahoo Finance window overflow")?;
    let end = input
        .window
        .end_exclusive
        .timestamp_nanos_opt()
        .ok_or("Yahoo Finance window overflow")?;
    let expected_labels: Vec<_> = input
        .sessions
        .iter()
        .filter(|(_, (open, _))| (start..end).contains(open))
        .map(|(label, _)| label.as_str())
        .collect();
    for symbol in &stream.symbols {
        check_cancel(input.canceled)?;
        let symbol = validate_yahoo_symbol(symbol).map_err(err)?;
        let (response, _) = fetch_with_retry(
            transport,
            &symbol,
            &input.window,
            "1d",
            input.max_attempts,
            sleep_enabled,
        )
        .map_err(err)?;
        source_hashes.push(json!({"symbol":symbol,"content_hash":format!("sha256:{:x}", Sha256::digest(response.body.as_bytes()))}));
        let data =
            decode_yahoo_chart_payload(&response.body, &symbol, YahooNullBarPolicy::RejectAnyNull)
                .map_err(err)?;
        if data.meta.exchange_timezone_name.as_deref() != Some(stream.timezone.as_str()) {
            return Err(
                "Yahoo Finance exchange timezone differs from the compiled calendar".into(),
            );
        }
        if stream.price_basis == BarPriceBasisV1::Raw && !data.splits.is_empty() {
            return Err(
                "execution_basis_unresolved: Yahoo Finance prices contain split adjustments".into(),
            );
        }
        let mut labels = Vec::new();
        for chunk in data.bars.chunks(input.batch_rows) {
            check_cancel(input.canceled)?;
            let mut rows = Vec::with_capacity(chunk.len());
            for bar in chunk {
                if bar.timestamp < input.window.start || bar.timestamp >= input.window.end_exclusive
                {
                    return Err("Yahoo Finance returned a bar outside the requested window".into());
                }
                let label = bar.timestamp.date_naive().to_string();
                let instant = bar
                    .timestamp
                    .timestamp_nanos_opt()
                    .ok_or("Yahoo Finance timestamp overflow")?;
                let time = input.resolver.resolve(&label, instant)?;
                if instant < time.bar_open_ns || instant > time.bar_close_ns {
                    return Err(
                        "Yahoo Finance bar timestamp differs from the official session".into(),
                    );
                }
                let (ratio, close) = if stream.price_basis == BarPriceBasisV1::SplitDividendAdjusted
                {
                    let adj = bar
                        .adj_close
                        .ok_or("Yahoo Finance adjusted close is missing")?;
                    (adj / bar.close, adj)
                } else {
                    (1.0, bar.close)
                };
                rows.push(CanonicalExecutionRow {
                    source_row_id: format!("{}:{symbol}:{instant}", input.source_identity),
                    stream_id: stream.stream_id.clone(),
                    symbol: symbol.clone(),
                    session_label: time.session_label,
                    event_ns: time.event_ns,
                    available_ns: time.available_ns,
                    open: bar.open * ratio,
                    high: bar.high * ratio,
                    low: bar.low * ratio,
                    close,
                    volume: bar.volume,
                });
                labels.push(label);
            }
            total += rows.len();
            writer.write(&execution_record_batch(&rows)?).map_err(err)?;
        }
        if labels != expected_labels {
            return Err("Yahoo Finance session coverage differs from the compiled calendar".into());
        }
    }
    writer.close().map_err(err)?;
    Ok(json!({"row_count":total,"source_hashes":source_hashes}))
}

fn execute(
    mut plan: IngressPlan,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
    yahoo: impl FnOnce(YahooExecution<'_>) -> Result<Value, String>,
) -> Result<Value, String> {
    check_cancel(canceled)?;
    let output = &plan.output_dir;
    if plan.schema_version != "desktop_market_data_ingress.v1"
        || plan.run_id.trim().is_empty()
        || plan.module.trim().is_empty()
        || !output.is_absolute()
        || output.file_name().is_none()
        || output.try_exists().map_err(err)?
        || !(1..=32_768).contains(&plan.batch_rows)
    {
        return Err(
            "Invalid compiled market data ingress plan or output directory already exists".into(),
        );
    }
    let manifest = &mut plan.draft_manifest;
    let stream = &manifest.execution_stream;
    let (provider, connector) = plan.source.identity();
    if stream.provider_id != provider
        || stream.connector_id != connector
        || manifest.lineage.execution.connector_id != connector
    {
        return Err("Compiled market data connector does not bind to the manifest".into());
    }
    if (!manifest.reference_streams.is_empty()
        && (provider != "binance"
            || stream.market_type != Some(crate::binance_market_data_ingress::BinanceMarket::UsdtPerpetual)
            || manifest.reference_streams.len() != 1))
        || manifest.tables.session_windows.len() != 1
        || manifest.tables.cash_open_quote_evidence.is_some()
        || manifest.tables.stock_basis_action_evidence.is_some()
    {
        return Err(
            "unsupported_ingress_evidence: this plan requires additional native producers".into(),
        );
    }
    let authority = &plan.session_window_authority;
    let calendar = manifest
        .calendars
        .get(&stream.calendar_id)
        .ok_or("Compiled calendar is missing")?;
    if authority.calendar_id != stream.calendar_id
        || authority.rules_version != calendar.rules_version
    {
        return Err("Compiled market data calendar authority differs".into());
    }
    let sessions = read_verified_session_window_authority(authority)?;
    let parent = output
        .parent()
        .ok_or("Market data output directory has no parent")?
        .canonicalize()
        .map_err(err)?;
    let output = parent.join(output.file_name().unwrap());
    let workspace = tempfile::tempdir_in(&parent).map_err(err)?;
    let ingress = workspace.path().join("ingress");
    let publication = workspace.path().join("publication");
    fs::create_dir(&ingress).map_err(err)?;
    fs::create_dir(&publication).map_err(err)?;
    let execution_path = plan_path(&ingress, &manifest.tables.execution_rows.path)?;
    let session_table = manifest
        .tables
        .session_windows
        .get_mut(&stream.calendar_id)
        .ok_or("Compiled session table is missing")?;
    session_table.row_count = sessions.len();
    fs::copy(
        &authority.table_path,
        plan_path(&ingress, &session_table.path)?,
    )
    .map_err(err)?;
    let mut execution_stream = serde_json::to_value(stream).map_err(err)?;
    execution_stream["row_key_kind"] = json!(if stream.bar_spec.unit == "day" {
        "session_label"
    } else {
        "event_timestamp"
    });
    let session_model = json!({"calendar_id":stream.calendar_id,"timezone":stream.timezone,"session_scope":stream.session_scope});
    progress(
        json!({"step":"market_data_ingress","provider":provider,"message":"Loading native market data"}),
    );
    let evidence = match &plan.source {
        Source::Csv { request } | Source::Parquet { request } => {
            let mut request = request.clone();
            if !request.is_object() {
                return Err("Local market data request must be an object".into());
            }
            request["stream_role"] = json!("execution");
            request["symbols"] = json!(stream.symbols);
            request["execution_stream"] = execution_stream;
            request["session_model"] = session_model;
            request["session_window_authority"] = serde_json::to_value(&authority).map_err(err)?;
            request["ingress_path"] = json!(execution_path);
            request["batch_rows"] = json!(plan.batch_rows);
            request["connector_id"] = json!(connector);
            let result = if provider == "csv" {
                let input: CsvMarketDataIngressInput =
                    serde_json::from_value(request).map_err(err)?;
                run_csv_market_data_ingress_with_checkpoint(input, |_| canceled()).map_err(err)?
            } else {
                let input: ParquetMarketDataIngressInput =
                    serde_json::from_value(request).map_err(err)?;
                run_parquet_market_data_ingress_with_checkpoint(input, |_| canceled())
                    .map_err(err)?
            };
            json!({"row_count":result.row_count,"source_hash":result.source_hash})
        }
        Source::Binance { request } | Source::Coinbase { request } => {
            let mut request = request.clone();
            if !request.is_object() || request.get("cash_execution_evidence").is_some() {
                return Err("unsupported_ingress_evidence: exchange cash sidecar requires a compiled evidence producer".into());
            }
            request["stream_role"] = json!("execution");
            request["output_path"] = json!(execution_path);
            request["output_root"] = json!(ingress);
            request["batch_rows"] = json!(plan.batch_rows);
            request["provider_id"] = json!(provider);
            request["connector_id"] = json!(connector);
            if request["source_identity"] != stream.stream_id {
                return Err(
                    "Exchange source identity differs from the compiled execution stream".into(),
                );
            }
            let interval = request["interval"].clone();
            let result = if provider == "binance" {
                request["symbols"] = json!(stream.symbols);
                if let Some(market) = stream.market_type {
                    request["market_type"] = json!(market);
                } else {
                    request.as_object_mut().unwrap().remove("market_type");
                }
                run_binance_market_data_ingress_service(request, canceled, progress)?
            } else {
                request["product_ids"] = json!(stream.symbols);
                run_coinbase_market_data_ingress_service(request, canceled, progress)?
            };
            if let Some(account_inputs) = result.get("account_inputs") {
                manifest.execution_stream.account_inputs =
                    Some(serde_json::from_value(account_inputs.clone()).map_err(err)?);
            }
            if let Some(hash) = result["archived_contract_spec_sha256"].as_str() {
                manifest.execution_stream.archived_contract_spec_sha256 = Some(hash.into());
            }
            if let Some(reference) = manifest.reference_streams.first() {
                let feature = serde_json::to_value(reference).map_err(err)?;
                let id = &reference.feature_id;
                let table = manifest.tables.reference_rows.get_mut(id).ok_or("Missing benchmark table")?;
                let evidence = run_binance_market_data_ingress_service(json!({
                    "schema_version":"binance_market_data_ingress_request.v1","provider_id":provider,"connector_id":connector,
                    "stream_role":"reference","feature_id":id,"source_identity":id,"symbol":feature["source"]["symbol"],
                    "start":feature["feature_identity"]["source"]["window"]["start"],
                    "end":feature["feature_identity"]["source"]["window"]["end_exclusive"],"interval":interval,
                    "batch_rows":plan.batch_rows,"max_live_bytes":64 * 1024 * 1024,"max_attempts":3,
                    "cancellation":{"token_id":plan.run_id,"checkpoint":"between_batches"},
                    "output_path":plan_path(&ingress, &table.path)?,"output_root":ingress
                }), canceled, progress)?;
                table.row_count = evidence["rows_completed"].as_u64().and_then(|count| usize::try_from(count).ok()).ok_or("Invalid benchmark row count")?;
            }
            json!({"row_count":result["rows_completed"],"source_hash":result["source_hash"],
                "account_inputs":result["account_inputs"],"archived_contract_spec_sha256":result["archived_contract_spec_sha256"]})
        }
        Source::Yahoo {
            start,
            end_exclusive,
            source_identity,
            max_attempts,
        } => {
            let resolver =
                ExecutionTimeResolver::new(&execution_stream, &session_model, authority)?;
            yahoo(YahooExecution {
                stream,
                resolver: &resolver,
                sessions: &sessions,
                window: YahooChartWindow {
                    start: DateTime::parse_from_rfc3339(start)
                        .map_err(err)?
                        .with_timezone(&Utc),
                    end_exclusive: DateTime::parse_from_rfc3339(end_exclusive)
                        .map_err(err)?
                        .with_timezone(&Utc),
                },
                source_identity,
                max_attempts: *max_attempts,
                batch_rows: plan.batch_rows,
                output: &execution_path,
                canceled,
            })?
        }
    };
    manifest.tables.execution_rows.row_count = evidence["row_count"]
        .as_u64()
        .and_then(|count| usize::try_from(count).ok())
        .filter(|count| *count > 0)
        .ok_or("Native connector produced no execution rows")?;
    if manifest.tables.cash_execution_evidence.is_some() {
        return Err(
            "unsupported_ingress_evidence: cash sidecar is required by the compiled manifest"
                .into(),
        );
    }
    progress(json!({"step":"market_data_seal","message":"Sealing and verifying market data"}));
    let seal = seal_market_data_bundle_v3_with_cancellation(
        MarketDataBundleV3SealInput {
            draft_manifest: plan.draft_manifest.clone(),
            ingress_root: ingress.to_string_lossy().into_owned(),
            output_root: publication.to_string_lossy().into_owned(),
            batch_rows: plan.batch_rows,
        },
        canceled,
    )?;
    let manifest: MarketDataBundleV3 = serde_json::from_reader(
        File::open(Path::new(&seal.bundle_root).join("manifest.json")).map_err(err)?,
    )
    .map_err(err)?;
    if manifest.calendars[&authority.calendar_id].logical_rows_hash != authority.logical_rows_hash {
        return Err("Sealed calendar differs from the compiled authority".into());
    }
    replay_market_data_bundle_v3_with_cancellation(
        MarketDataBundleV3ReplayInput {
            manifest: manifest.clone(),
            bundle_root: seal.bundle_root,
            batch_rows: plan.batch_rows,
        },
        canceled,
    )?;
    write_app_evidence(&publication, &output, &plan, provider, &manifest, &evidence)?;
    check_cancel(canceled)?;
    fs::rename(&publication, &output).map_err(err)?;
    Ok(
        json!({"status":"completed","bundle_id":manifest.bundle_id,"content_hash":manifest.seal.content_hash,
        "bundle_root":output.join(&manifest.bundle_id),"dataloader_health":output.join("dataloader_health.json"),
        "data_lineage_manifest":output.join("data_lineage_manifest.json")}),
    )
}

fn write_app_evidence(
    publication: &Path,
    output: &Path,
    plan: &IngressPlan,
    provider: &str,
    manifest: &MarketDataBundleV3,
    evidence: &Value,
) -> Result<(), String> {
    let stream = &manifest.execution_stream;
    let execution = &manifest.tables.execution_rows;
    let columns: Vec<_> = execution
        .ordered_fields
        .iter()
        .map(|field| &field.name)
        .collect();
    let health = json!({
        "schema_version":"1.0","contract_id":"lo2cin4bt-app-dataloader-health-v1",
        "run_id":plan.run_id,"source_list":[{"source_id":"market_data","uri":provider,"join_mode":"primary"}],
        "primary_source":"market_data","missing_ratio":0.0,"audit_available":false,"fill_ratio":null,
        "stale_ratio":null,"max_age_bars":null,"join_mode":"primary","calendar_id":stream.calendar_id,
        "source_audit_id":null,"warnings":[],"errors":[]
    });
    let bundle_file = output.join(&manifest.bundle_id).join("manifest.json");
    let execution_file = output.join(&manifest.bundle_id).join(&execution.path);
    let physical = publication.join(&manifest.bundle_id);
    let manifest_hash = file_hash(&physical.join("manifest.json"))?;
    let file_hash = file_hash(&physical.join(&execution.path))?;
    let health_hash = format!(
        "sha256:{:x}",
        Sha256::digest(serde_json::to_vec(&health).map_err(err)?)
    );
    let local = matches!(provider, "csv" | "parquet");
    let window = match &plan.source {
        Source::Yahoo {
            start,
            end_exclusive,
            ..
        } => (json!(start), json!(end_exclusive)),
        Source::Binance { request } | Source::Coinbase { request } => {
            (request["start"].clone(), request["end"].clone())
        }
        _ => (Value::Null, Value::Null),
    };
    let bar_spec = json!({"aggregation":stream.bar_spec.aggregation,"step":stream.bar_spec.step,
        "unit":stream.bar_spec.unit,"price_type":stream.bar_spec.price_type,
        "alignment":if stream.timezone == "UTC" { "utc_boundary" } else { "session_open" }});
    let identity_hash = format!(
        "sha256:{:x}",
        Sha256::digest(
            serde_json::to_vec(&json!({
                "execution_stream":stream,"input_evidence":evidence,
            }))
            .map_err(err)?
        )
    );
    let warnings = ["Lineage status is partial; unknown claims require manual review."];
    let lineage = json!({
        "schema_version":"1.0","contract_id":"lo2cin4bt-app-data-lineage-manifest-v1",
        "run_id":plan.run_id,"module":plan.module,"generated_at":Utc::now().to_rfc3339(),
        "lineage_status":"partial","coverage_level":"run","config":{},
        "input_sources":[{
            "source_id":"market_data","source_type": if local {"file"} else {"provider"},
            "provider":provider,"uri_or_path":provider,"symbols":stream.symbols,"timezone":stream.timezone,
            "calendar_id":stream.calendar_id,"adjustment_policy":stream.price_basis,
            "requested_start":window.0,"requested_end":window.1,"actual_start":null,"actual_end":null,
            "external_execution_stream_id":stream.stream_id,"external_execution_bar_spec":bar_spec,
            "decision_stream_id":null,"decision_bar_spec":null,
            "content_hash":file_hash,"path_hash":null,"identity_hash":identity_hash
        }],
        "consumed_data_snapshot":{"schema_version":"consumed_data_snapshot.v1","status":"captured",
            "path":execution_file,"format":"parquet","content_hash":file_hash,"row_count":execution.row_count,
            "column_list":columns},
        "universe_provenance":{"schema_version":"universe_provenance.v1","source_type":"unknown",
            "source_ref":null,"policy":null,"as_of_date":null,"configured_symbols":stream.symbols,
            "runtime_symbols":stream.symbols,"window_count":0,"window_source_snapshots":[],
            "point_in_time_constituents":false,"delisted_policy":null,"survivorship_bias_risk":"unknown",
            "provenance_status":"review","warnings":[]},
        "factor_feature_audit":{"schema_version":"factor_feature_audit.v1","status":"not_applicable",
            "point_in_time_required":false,"feature_lag_verified":false,"lookahead_guard_verified":false,
            "warnings":[],"errors":[]},
        "transformations":[{"name":"sealed_market_data_ingress","status":"proven","details":{
            "connector_id":stream.connector_id,"source_evidence":evidence,"bundle_id":manifest.bundle_id,
            "seal_hash":manifest.seal.content_hash,"calendar_hash":manifest.calendars[&stream.calendar_id].logical_rows_hash}}],
        "audit":{"row_count":execution.row_count,"column_list":columns,"missing_ratio":0.0,
            "audit_available":false,"fill_ratio":null,"stale_ratio":null,"duplicate_timestamp_count":0,
            "monotonic_time":true,"source_audit_id":null,"warnings":warnings,"errors":[]},
        "validity_flags":{"point_in_time_known":false,"survivorship_known":false,"corporate_actions_known":false,
            "feature_lag_verified":false,"lookahead_guard_verified":false},
        "lineage_claims":{"proven":["Sealed execution rows and calendar passed hash verification"],
            "inferred":[],"unknown":["Point-in-time universe and corporate-action completeness"]},
        "linked_artifacts":[
            {"artifact_type":"dataloader_health","path":output.join("dataloader_health.json"),"content_hash":health_hash,"status":"recorded"},
            {"artifact_type":"market_data_bundle_manifest","path":bundle_file,"content_hash":manifest_hash,"status":"recorded"}
        ],
        "windows":[],"derived_from_artifacts":[]
    });
    for (name, value) in [
        ("dataloader_health.json", health),
        ("data_lineage_manifest.json", lineage),
    ] {
        let mut file = File::create_new(publication.join(name)).map_err(err)?;
        serde_json::to_writer(&mut file, &value).map_err(err)?;
        file.sync_all().map_err(err)?;
    }
    Ok(())
}

fn file_hash(path: &Path) -> Result<String, String> {
    let mut hash = Sha256::new();
    std::io::copy(&mut File::open(path).map_err(err)?, &mut hash).map_err(err)?;
    Ok(format!("sha256:{:x}", hash.finalize()))
}

#[cfg(test)]
mod tests;
