//! Run native provider ingress and publish a verified bundle with its app evidence.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};

use chrono::{DateTime, TimeZone, Utc};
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
    canonical_execution_rows_live_bytes, execution_record_batch, execution_schema,
    reference_record_batch, reference_schema, sort_execution_rows, CanonicalExecutionRow,
    CanonicalReferenceRow,
};
use crate::market_data_kernel::{
    read_verified_session_window_authority, replay_market_data_bundle_v3_with_cancellation,
    seal_market_data_bundle_v3_with_cancellation, ExecutionTimeResolver, MarketDataBundleV3,
    MarketDataBundleV3ReplayInput, MarketDataBundleV3SealInput, ReferenceSource, ReferenceStream,
    SessionWindowAuthorityInput,
};
use crate::parquet_market_data_ingress::{
    run_parquet_market_data_ingress_with_checkpoint, ParquetMarketDataIngressInput,
};
use crate::yahoo_market_data_ingress::{
    decode_yahoo_chart_payload, decode_yahoo_stock_payload, fetch_with_retry, validate_yahoo_symbol, YahooChartTransport,
    YahooChartError, YahooChartWindow, YahooNullBarPolicy, YahooReqwestTransport, YAHOO_CONNECTOR_ID,
};

mod cash;
mod broker;
mod futu;
mod ibkr;
mod reuse;
pub(super) use reuse::reuse;

/// The compiler supplies the draft manifest and the independent calendar authority.
/// Provider-specific options retain the native connector's existing wire contract.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IngressPlan {
    #[serde(default)]
    dataset_root: Option<PathBuf>,
    schema_version: String,
    run_id: String,
    module: String,
    output_dir: PathBuf,
    draft_manifest: MarketDataBundleV3,
    session_window_authority: SessionWindowAuthorityInput,
    #[serde(default)]
    reference_calendar_authorities: Vec<SessionWindowAuthorityInput>,
    #[serde(default)]
    cash: Option<CashPlan>,
    source: Source,
    batch_rows: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CashPlan {
    capability: Value,
    instrument_terms: Value,
    score_end: Option<String>,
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
    Futu { start: String, end_exclusive: String, options: Value },
    Ibkr { start: String, end_exclusive: String, options: Value },
    #[serde(alias = "yfinance")]
    Yahoo {
        start: String,
        requested_start: Option<String>,
        end_exclusive: String,
        source_identity: String,
        max_attempts: usize,
        #[serde(default)]
        common_available: bool,
    },
}

impl Source {
    fn identity(&self) -> (&'static str, &'static str) {
        match self {
            Self::Csv { .. } => ("csv", "csv_rust_v1"),
            Self::Parquet { .. } => ("parquet", "parquet_rust_v1"),
            Self::Binance { .. } => ("binance", "binance_rust_v1"),
            Self::Coinbase { .. } => ("coinbase", "coinbase_rust_v1"),
            Self::Futu { .. } => ("futu", "futu_rust_v1"),
            Self::Ibkr { .. } => ("ibkr", "ibkr_rust_v1"),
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

fn row_count(value: &Value) -> Result<usize, String> {
    value
        .as_u64()
        .and_then(|count| usize::try_from(count).ok())
        .filter(|count| *count > 0)
        .ok_or_else(|| "Native connector produced no data rows".into())
}

fn yahoo_window(start: &str, end: &str) -> Result<YahooChartWindow, String> {
    Ok(YahooChartWindow {
        start: crate::strategy_compiler::instant(start).map_err(err)?,
        end_exclusive: crate::strategy_compiler::instant(end).map_err(err)?,
    })
}

mod local_reference;
pub(super) use local_reference::dataset_path;

fn yahoo_reference(
    reference: &ReferenceStream,
    sessions: &BTreeMap<String, (i64, i64)>,
    output: &Path,
    transport: &mut impl YahooChartTransport,
    (max_attempts, sleep_enabled): (usize, bool),
    shared_history_start: Option<DateTime<Utc>>,
    canceled: &dyn Fn() -> bool,
) -> Result<usize, String> {
    let ReferenceSource::ProviderBars {
        provider_id,
        symbol,
    } = &reference.source
    else {
        return Err("Yahoo reference requires provider bars".into());
    };
    if provider_id != "yfinance" || reference.bar_spec.unit != "day" || reference.bar_spec.step != 1
    {
        return Err("Yahoo reference requires a daily Yahoo Finance stream".into());
    }
    let feature = serde_json::to_value(&reference.feature_identity).map_err(err)?;
    let range = &feature["source"]["window"];
    let mut window = yahoo_window(
        range["start"]
            .as_str()
            .ok_or("Missing Yahoo reference start")?,
        range["end_exclusive"]
            .as_str()
            .ok_or("Missing Yahoo reference end")?,
    )?;
    if let Some(start) = shared_history_start {
        window.start = start;
    }
    let symbol = validate_yahoo_symbol(symbol).map_err(err)?;
    check_cancel(canceled)?;
    let (response, _) = fetch_with_retry(
        transport,
        &symbol,
        &window,
        "1d",
        max_attempts,
        sleep_enabled,
    )
    .map_err(err)?;
    let data =
        decode_yahoo_chart_payload(&response.body, &symbol, YahooNullBarPolicy::RejectAnyNull)
            .map_err(err)?;
    if data.meta.exchange_timezone_name.as_deref() != Some(&reference.timezone) {
        return Err("Yahoo reference timezone differs from its calendar".into());
    }
    let lag =
        crate::market_data_kernel::parse_pt_seconds_ns(reference.availability_identity.lag())?;
    let mut writer = ArrowWriter::try_new(
        File::create_new(output).map_err(err)?,
        reference_schema(),
        None,
    )
    .map_err(err)?;
    for chunk in data.bars.chunks(8192) {
        check_cancel(canceled)?;
        let mut rows = Vec::with_capacity(chunk.len());
        for bar in chunk {
            let label = bar.timestamp.date_naive().to_string();
            let instant = bar
                .timestamp
                .timestamp_nanos_opt()
                .ok_or("Yahoo reference timestamp overflow")?;
            let (open, close) = sessions
                .get(&label)
                .ok_or("Yahoo reference session is missing")?;
            if bar.timestamp < window.start
                || bar.timestamp >= window.end_exclusive
                || instant < *open
                || instant > *close
            {
                return Err("Yahoo reference timestamp falls outside its official session or request window".into());
            }
            rows.push(CanonicalReferenceRow {
                feature_id: reference.feature_id.clone(),
                symbol: symbol.clone(),
                value: bar.close,
                event_ns: *close,
                available_ns: close
                    .checked_add(lag)
                    .ok_or("Yahoo reference availability overflow")?,
                source_session_label: label,
                source_row_id: format!("{}:{symbol}:{instant}", reference.feature_id),
            });
        }
        writer.write(&reference_record_batch(&rows)?).map_err(err)?;
    }
    writer.close().map_err(err)?;
    Ok(data.bars.len())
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
    let plan: IngressPlan = serde_json::from_value(payload).map_err(err)?;
    let mut transport = matches!(plan.source, Source::Yahoo { .. })
        .then(YahooReqwestTransport::new)
        .transpose()
        .map_err(err)?;
    execute(plan, canceled, progress, transport.as_mut(), true)
}

pub(super) fn run_with_yahoo_transport(
    payload: Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
    transport: &mut impl YahooChartTransport,
) -> Result<Value, String> {
    execute(
        serde_json::from_value(payload).map_err(err)?,
        canceled,
        progress,
        Some(transport),
        false,
    )
}

struct YahooExecution<'a> {
    stream: &'a crate::market_data_kernel::ExecutionStream,
    resolver: &'a ExecutionTimeResolver,
    sessions: &'a std::collections::BTreeMap<String, (i64, i64)>,
    window: YahooChartWindow,
    requested_start: DateTime<Utc>,
    source_identity: &'a str,
    max_attempts: usize,
    batch_rows: usize,
    output: &'a Path,
    canceled: &'a dyn Fn() -> bool,
    common_available: bool,
    receipt_root: &'a Path,
}

fn yahoo_execution(
    input: YahooExecution<'_>,
    transport: &mut impl YahooChartTransport,
    sleep_enabled: bool,
    mut stock: Option<&mut cash::StockEvidence<'_>>,
) -> Result<(Value, Option<String>), String> {
    let stream = input.stream;
    if stream.bar_spec.unit != "day"
        || stream.bar_spec.step != 1
        || !(input.window.start..input.window.end_exclusive).contains(&input.requested_start)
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
    let mut execution_rows = Vec::new();
    let mut source_hashes = Vec::new();
    let mut downloads = Vec::new();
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
    // A historical fetch spans both windows. Only execution parents can reach
    // the simulation, while the original response binds all required actions.
    let historical = stock.as_ref().is_some_and(|s| s.historical);
    let warmup = input.window.start < input.requested_start;
    let fetch_window = stock.as_ref().filter(|s| s.historical)
        .map_or(&input.window, |s| &s.required).clone();
    let required_end = fetch_window.end_exclusive.timestamp_nanos_opt()
        .ok_or("Yahoo Finance required window overflow")?;
    let missing_bar = |symbol: &str, label: &str| -> String {
        format!("yahoo_required_bar_missing_fields: symbol={symbol} date={label} missing_fields=[open, high, low, close, volume, adjclose] required_range={}..{} (end exclusive)",
            fetch_window.start.date_naive(), fetch_window.end_exclusive.date_naive())
    };
    let expected_labels: Vec<_> = input
        .sessions
        .iter()
        .filter(|(_, (open, _))| (start..required_end).contains(open))
        .map(|(label, _)| label.as_str())
        .collect();
    for (index, symbol) in stream.symbols.iter().enumerate() {
        check_cancel(input.canceled)?;
        let symbol = validate_yahoo_symbol(symbol).map_err(err)?;
        let (response, _) = fetch_with_retry(
            transport,
            &symbol,
            &fetch_window,
            "1d",
            input.max_attempts,
            sleep_enabled,
        )
        .map_err(err)?;
        let retrieved_at = Utc::now();
        let sha = format!("{:x}", Sha256::digest(response.body.as_bytes()));
        source_hashes.push(json!({"symbol":symbol,"content_hash":format!("sha256:{sha}")}));
        // A common start can align different histories only after every row has passed validation.
        let data = match &stock {
            Some(stock) => decode_yahoo_stock_payload(&response.body, &symbol, &stock.required, historical),
            None => decode_yahoo_chart_payload(&response.body, &symbol, YahooNullBarPolicy::RejectAnyNull),
        }.map_err(|error| match (error, expected_labels.first()) {
            (YahooChartError::EmptyBars, Some(label)) if historical => missing_bar(&symbol, label),
            (error, _) => err(error),
        })?;
        if historical && input.sessions.values().any(|(open, close)| {
            (start..required_end).contains(open) && Utc.timestamp_nanos(*close) > retrieved_at
        }) {
            return Err(format!("historical_cutoff includes an unclosed session for {symbol}"));
        }
        if data.meta.exchange_timezone_name.as_deref() != Some(stream.timezone.as_str()) {
            return Err(
                "Yahoo Finance exchange timezone differs from the compiled calendar".into(),
            );
        }
        if stock.is_none() && stream.price_basis == BarPriceBasisV1::Raw && !data.splits.is_empty()
        {
            return Err(
                "execution_basis_unresolved: Yahoo Finance prices contain split adjustments".into(),
            );
        }
        if let Some(stock) = stock.as_deref_mut() {
            stock.receipt(
                save_chart_receipt(
                    input.receipt_root,
                    index,
                    false,
                    &symbol,
                    &fetch_window,
                    (&response.body, &sha),
                    retrieved_at,
                )?,
                false,
            );
        }
        downloads.push((symbol, data, sha));
    }
    let common_start = if warmup || (input.common_available && !historical) {
        downloads
            .iter()
            .map(|(_, data, _)| data.first_session(warmup.then_some(input.requested_start.date_naive())))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .max()
            .map(|date| date.to_string())
    } else {
        None
    };
    for (index, (symbol, data, sha)) in downloads.into_iter().enumerate() {
        // Validate each symbol from its own first bar before common alignment.
        // A later IPO must never hide a gap in another symbol's history.
        let first = if common_start.is_some() {
            Some(data.first_session(None)?.to_string())
        } else {
            None
        };
        let offset = expected_labels.partition_point(|label| first.as_deref().is_some_and(|s| *label < s));
        let expected_labels = &expected_labels[offset..];
        let mut labels = Vec::new();
        let mut source_rows = Vec::new();
        for chunk in data.bars.chunks(input.batch_rows) {
            check_cancel(input.canceled)?;
            let mut rows = Vec::with_capacity(chunk.len());
            for bar in chunk {
                if bar.timestamp < fetch_window.start || bar.timestamp >= fetch_window.end_exclusive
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
                let before_common = common_start.as_deref().is_some_and(|start| label.as_str() < start);
                labels.push(label);
                if before_common || instant >= end {
                    continue;
                }
                let (ratio, close) = if stock.is_none()
                    && stream.price_basis == BarPriceBasisV1::SplitDividendAdjusted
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
            }
            source_rows.extend(rows);
        }
        if labels != expected_labels {
            let missing = expected_labels.iter().find(|label| labels.binary_search_by(|s| s.as_str().cmp(label)).is_err());
            if let Some(date) = missing.filter(|_| historical) {
                return Err(missing_bar(&symbol, date));
            }
            return Err("Yahoo Finance session coverage differs from the compiled calendar".into());
        }
        if let Some(stock) = stock.as_deref_mut() {
            stock.append_parent(&data, &source_rows, &sha)?;
        }
        if let Some(stock) = stock.as_deref_mut().filter(|s| !s.historical) {
            let window = YahooChartWindow {
                start: input.window.end_exclusive,
                end_exclusive: stock.required.end_exclusive,
            };
            check_cancel(input.canceled)?;
            let (response, _) = fetch_with_retry(
                transport,
                &symbol,
                &window,
                "1d",
                input.max_attempts,
                sleep_enabled,
            )
            .map_err(err)?;
            let retrieved_at = Utc::now();
            let tail = decode_yahoo_stock_payload(&response.body, &symbol, &stock.required, false)
                .map_err(err)?;
            if tail.meta.exchange_timezone_name.as_deref() != Some(stream.timezone.as_str())
                || tail.bars.iter().any(|bar| {
                    bar.timestamp < window.start || bar.timestamp >= window.end_exclusive
                })
            {
                return Err(
                    "Yahoo stock basis tail differs from the declared source window".into(),
                );
            }
            let sha = format!("{:x}", Sha256::digest(response.body.as_bytes()));
            stock.receipt(
                save_chart_receipt(
                    input.receipt_root,
                    index,
                    true,
                    &symbol,
                    &window,
                    (&response.body, &sha),
                    retrieved_at,
                )?,
                true,
            );
            stock.append_tail(&tail, &sha)?;
        }
        execution_rows.extend(source_rows);
        if canonical_execution_rows_live_bytes(&execution_rows)
            > crate::yahoo_market_data_ingress::YAHOO_MAX_LIVE_BYTES
        {
            return Err("Yahoo execution rows exceed the native working set budget".into());
        }
    }
    sort_execution_rows(&mut execution_rows);
    for rows in execution_rows.chunks(input.batch_rows) {
        check_cancel(input.canceled)?;
        writer.write(&execution_record_batch(rows)?).map_err(err)?;
    }
    writer.close().map_err(err)?;
    Ok((json!({"row_count":execution_rows.len(),"source_hashes":source_hashes}), common_start))
}

/// Preserve the original session labels and exchange clocks. The basis tail
/// has already been validated against the full authority before this slice.
fn trim_yahoo_calendar(
    authority: &SessionWindowAuthorityInput,
    destination: &Path,
    table: &mut crate::market_data_kernel::TableSpec,
    offset: usize,
    count: usize,
) -> Result<String, String> {
    use crate::market_data_logical_hash::LogicalRecordBatchHasher;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let mut original = LogicalRecordBatchHasher::new(table.ordered_fields.clone(), table.row_count)?;
    let mut retained = LogicalRecordBatchHasher::new(table.ordered_fields.clone(), count)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&authority.table_path).map_err(err)?
    ).map_err(err)?;
    let mut writer = ArrowWriter::try_new(
        File::create(destination).map_err(err)?, builder.schema().clone(), None
    ).map_err(err)?;
    let mut position = 0;
    for batch in builder.build().map_err(err)? {
        let batch = batch.map_err(err)?;
        original.update_batch(&batch)?;
        let start = offset.max(position);
        let end = (offset + count).min(position + batch.num_rows());
        if start < end {
            let slice = batch.slice(start - position, end - start);
            retained.update_batch(&slice)?;
            writer.write(&slice).map_err(err)?;
        }
        position += batch.num_rows();
    }
    if original.finish() != authority.logical_rows_hash || offset + count > position {
        return Err("Yahoo session slice differs from the compiled authority".into());
    }
    writer.close().map_err(err)?;
    table.row_count = count;
    Ok(retained.finish())
}

fn save_chart_receipt(
    publication: &Path,
    index: usize,
    tail: bool,
    symbol: &str,
    window: &YahooChartWindow,
    (body, sha): (&str, &str),
    retrieved_at: DateTime<Utc>,
) -> Result<Value, String> {
    use std::io::Write;
    let name = format!(
        "provider_receipts/yahoo_{}_{index}.json",
        if tail { "tail" } else { "execution" }
    );
    let mut file = File::create_new(plan_path(publication, &name)?).map_err(err)?;
    file.write_all(body.as_bytes()).map_err(err)?;
    file.sync_all().map_err(err)?;
    Ok(
        json!({"path":name,"media_type":"application/json","sha256":sha,"symbol":symbol,
        "retrieved_at_utc":retrieved_at.to_rfc3339(),
        "window":{"start":window.start.to_rfc3339(),"end_exclusive":window.end_exclusive.to_rfc3339()},
        "provider_parameters":{"interval":"1d","events":"div,splits","includeAdjustedClose":true}}),
    )
}

fn execute(
    mut plan: IngressPlan,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
    transport: Option<&mut impl YahooChartTransport>,
    sleep_enabled: bool,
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
        && !matches!(provider, "binance" | "coinbase" | "yfinance" | "futu" | "ibkr"))
        || manifest.tables.cash_open_quote_evidence.is_some()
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
    let mut calendar_hash = authority.logical_rows_hash.clone();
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
    let mut calendars = BTreeMap::from([(stream.calendar_id.clone(), sessions.clone())]);
    for calendar in &plan.reference_calendar_authorities {
        let registered = manifest
            .calendars
            .get(&calendar.calendar_id)
            .ok_or("Missing reference calendar")?;
        if calendar.rules_version != registered.rules_version
            || calendar.logical_rows_hash != registered.logical_rows_hash
            || calendars
                .insert(
                    calendar.calendar_id.clone(),
                    read_verified_session_window_authority(calendar)?,
                )
                .is_some()
        {
            return Err("Duplicate or mismatched reference calendar authority".into());
        }
    }
    if manifest.tables.session_windows.len() != calendars.len() {
        return Err("Compiled session calendars differ from their authorities".into());
    }
    for calendar in std::iter::once(authority).chain(&plan.reference_calendar_authorities) {
        let table = manifest
            .tables
            .session_windows
            .get_mut(&calendar.calendar_id)
            .ok_or("Missing session table")?;
        table.row_count = calendars[&calendar.calendar_id].len();
        fs::copy(&calendar.table_path, plan_path(&ingress, &table.path)?).map_err(err)?;
    }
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
        Source::Futu { start, end_exclusive, options }
        | Source::Ibkr { start, end_exclusive, options } => {
            let window = yahoo_window(start, end_exclusive)?;
            let authorities = std::iter::once(authority)
                .chain(&plan.reference_calendar_authorities)
                .map(|authority| (authority.calendar_id.clone(), authority)).collect();
            broker::Ingress {
                root: &ingress, options, window: (window.start, window.end_exclusive),
                calendars: &calendars, authorities: &authorities, batch_rows: plan.batch_rows, canceled,
            }.run(manifest)?
        }
        Source::Csv { request } | Source::Parquet { request } => {
            let mut request = request.clone();
            if !request.is_object() {
                return Err("Local market data request must be an object".into());
            }
            request["stream_role"] = json!("execution");
            request["symbols"] = json!(stream.symbols);
            request["execution_stream"] = execution_stream;
            request["session_model"] = session_model;
            request["session_window_authority"] = serde_json::to_value(authority).map_err(err)?;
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
            if let Some(cash) = &plan.cash {
                request["cash_execution_evidence"] = json!({
                    "schema_version":"cash_execution_evidence.v2","output_root":ingress,
                    "cash_quantity_capability":cash.capability,"instrument_terms":cash.instrument_terms,
                    "capability":{"schema_version":"loader_connector_ownership_capability.v1",
                        "allocator_root":ingress,"stream_role":"execution","canonical_source_id":stream.stream_id,
                        "cleanup_authority":"exact_allocator_issued_root_only","ownership_token":plan.run_id}
                });
                request["session_windows"] = json!(sessions.iter().map(|(label,(open,close))| {
                    json!({"session_label":label,"open_timestamp":Utc.timestamp_nanos(*open).to_rfc3339(),
                        "close_timestamp":Utc.timestamp_nanos(*close).to_rfc3339()})
                }).collect::<Vec<_>>());
                request["calendar_rules_version"] = json!(authority.rules_version);
            }
            let interval = request["interval"].clone();
            let granularity = request["granularity_seconds"].clone();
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
            if let Some(table) = &mut manifest.tables.cash_execution_evidence {
                let descriptor = &result["cash_execution_evidence_artifact"];
                if descriptor["artifact_relative_path"] != table.path || plan.cash.is_none() {
                    return Err(
                        "Exchange connector did not return the compiled cash evidence table".into(),
                    );
                }
                table.row_count = row_count(&result["rows_completed"])?;
            }
            if let Some(account_inputs) = result.get("account_inputs") {
                manifest.execution_stream.account_inputs =
                    Some(serde_json::from_value(account_inputs.clone()).map_err(err)?);
            }
            if let Some(hash) = result["archived_contract_spec_sha256"].as_str() {
                manifest.execution_stream.archived_contract_spec_sha256 = Some(hash.into());
            }
            for reference in &manifest.reference_streams {
                let feature = serde_json::to_value(reference).map_err(err)?;
                let id = &reference.feature_id;
                let table = manifest
                    .tables
                    .reference_rows
                    .get_mut(id)
                    .ok_or("Missing benchmark table")?;
                let mut request = json!({
                    "schema_version":format!("{provider}_market_data_ingress_request.v1"),"provider_id":provider,"connector_id":connector,
                    "stream_role":"reference","feature_id":id,"source_identity":id,"symbol":feature["source"]["symbol"],
                    "start":feature["feature_identity"]["source"]["window"]["start"],
                    "end":feature["feature_identity"]["source"]["window"]["end_exclusive"],
                    "batch_rows":plan.batch_rows,"max_live_bytes":64 * 1024 * 1024,"max_attempts":3,
                    "cancellation":{"token_id":plan.run_id,"checkpoint":"between_batches"},
                    "output_path":plan_path(&ingress, &table.path)?,"output_root":ingress
                });
                let evidence = if provider == "binance" {
                    request["interval"] = interval.clone();
                    run_binance_market_data_ingress_service(request, canceled, progress)?
                } else {
                    request["granularity_seconds"] = granularity.clone();
                    request["product_id"] = request["symbol"].clone();
                    run_coinbase_market_data_ingress_service(request, canceled, progress)?
                };
                table.row_count = row_count(&evidence["rows_completed"])?;
            }
            json!({"row_count":result["rows_completed"],"source_hash":result["source_hash"],
                "account_inputs":result["account_inputs"],"archived_contract_spec_sha256":result["archived_contract_spec_sha256"]})
        }
        Source::Yahoo {
            start,
            requested_start,
            end_exclusive,
            source_identity,
            max_attempts,
            common_available,
        } => {
            let transport = transport.ok_or("Yahoo transport is missing")?;
            let resolver =
                ExecutionTimeResolver::new(&execution_stream, &session_model, authority)?;
            let window = yahoo_window(start, end_exclusive)?;
            let needs_history = plan.cash.as_ref().is_some_and(|cash| {
                matches!(
                    cash.capability["execution_timing"]["reference_policy"].as_str(),
                    Some("previous_completed_close" | "decision_completed_close")
                )
            });
            let requested_start = crate::strategy_compiler::instant(
                requested_start.as_deref().unwrap_or(start)
            ).map_err(err)?;
            let mut stock = match (
                &plan.cash,
                &manifest.tables.cash_execution_evidence,
                &manifest.tables.stock_basis_action_evidence,
            ) {
                (Some(plan), Some(cash), Some(stock)) => {
                    Some(cash::StockEvidence::new(cash, stock, plan, &ingress, &window)?)
                }
                (None, None, None) => None,
                _ => return Err("Yahoo cash evidence plan and stock sidecar differ".into()),
            };
            let (result, common_start) = yahoo_execution(
                YahooExecution {
                    stream,
                    resolver: &resolver,
                    sessions: &sessions,
                    window: window.clone(),
                    requested_start,
                    source_identity,
                    max_attempts: *max_attempts,
                    batch_rows: plan.batch_rows,
                    output: &execution_path,
                    canceled,
                    common_available: *common_available,
                    receipt_root: &publication,
                },
                transport,
                sleep_enabled,
                stock.as_mut(),
            )?;
            let mut execution_start = window.start;
            if window.start < requested_start {
                let first = common_start.as_deref().ok_or("Missing first Yahoo session")?;
                execution_start = crate::strategy_compiler::instant(first).map_err(err)?;
                let offset = sessions.keys().take_while(|s| s.as_str() < first).count();
                let count = row_count(&result["row_count"])? / stream.symbols.len();
                if offset != 0 || count != sessions.len() {
                    let table = manifest.tables.session_windows.get_mut(&stream.calendar_id)
                        .ok_or("Missing Yahoo session table")?;
                    calendar_hash = trim_yahoo_calendar(
                        authority, &plan_path(&ingress, &table.path)?, table, offset, count,
                    )?;
                }
            }
            if let Some(stock) = stock {
                let (cash_count, stock_count, binding) = stock.finish(&stream.timezone)?;
                let cash_table = manifest
                    .tables
                    .cash_execution_evidence
                    .as_mut()
                    .ok_or("Missing Yahoo cash table")?;
                cash_table.row_count = cash_count;
                let stock_table = manifest
                    .tables
                    .stock_basis_action_evidence
                    .as_mut()
                    .ok_or("Missing Yahoo stock table")?;
                stock_table.row_count = stock_count;
                stock_table.stock_price_basis_policy = Some(binding);
            }
            for reference in &manifest.reference_streams {
                let table = manifest
                    .tables
                    .reference_rows
                    .get_mut(&reference.feature_id)
                    .ok_or("Missing Yahoo reference table")?;
                if matches!(&reference.source, ReferenceSource::LocalFile { .. }) {
                    table.row_count = local_reference::ingest(
                        plan.dataset_root.as_deref().ok_or("Missing dataset root")?,
                        reference, &plan_path(&ingress, &table.path)?,
                        &YahooChartWindow {start: execution_start, ..window.clone()}, canceled,
                    )?;
                    continue;
                }
                table.row_count = yahoo_reference(
                    reference,
                    &calendars[&reference.calendar_id],
                    &plan_path(&ingress, &table.path)?,
                    transport,
                    (*max_attempts, sleep_enabled),
                    (needs_history && reference.calendar_id == stream.calendar_id)
                        .then_some(execution_start),
                    canceled,
                )?;
            }
            result
        }
    };
    manifest.tables.execution_rows.row_count = row_count(&evidence["row_count"])?;
    crate::market_data_kernel::prepare_stock_ingress(manifest, &ingress, &execution_path)?;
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
    if manifest.calendars[&authority.calendar_id].logical_rows_hash != calendar_hash {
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
    let window = match &plan.source {
        Source::Yahoo { start, requested_start, end_exclusive, .. } =>
            (json!(requested_start.as_ref().unwrap_or(start)), json!(end_exclusive)),
        Source::Futu { start, end_exclusive, .. }
        | Source::Ibkr { start, end_exclusive, .. } => (json!(start), json!(end_exclusive)),
        Source::Binance { request } | Source::Coinbase { request } => {
            (request["start"].clone(), request["end"].clone())
        }
        _ => (Value::Null, Value::Null),
    };
    write_app_evidence(&publication, &plan.run_id, &plan.module, window, &manifest, &evidence, None)?;
    publish(&publication, &output, &manifest, canceled)
}

fn publish(publication: &Path, output: &Path, manifest: &MarketDataBundleV3, canceled: &dyn Fn() -> bool) -> Result<Value, String> {
    check_cancel(canceled)?;
    fs::rename(publication, output).map_err(err)?;
    Ok(
        json!({"status":"completed","bundle_id":manifest.bundle_id,"content_hash":manifest.seal.content_hash,
        "bundle_root":output.join(&manifest.bundle_id),"dataloader_health":output.join("dataloader_health.json"),
        "data_lineage_manifest":output.join("data_lineage_manifest.json")}),
    )
}

fn linked_tables(manifest: &MarketDataBundleV3) -> impl Iterator<Item = &crate::market_data_kernel::TableSpec> {
    manifest.tables.reference_rows.values()
        .chain(manifest.tables.session_windows.values())
        .chain(manifest.tables.eligibility_mapping.iter())
        .chain(manifest.tables.cash_execution_evidence.iter())
        .chain(manifest.tables.stock_basis_action_evidence.iter())
        .chain(manifest.tables.cash_open_quote_evidence.iter())
}

fn write_app_evidence(
    publication: &Path,
    run_id: &str,
    module: &str,
    window: (Value, Value),
    manifest: &MarketDataBundleV3,
    evidence: &Value,
    reuse: Option<&crate::preflight::SealedBundleReuse>,
) -> Result<(), String> {
    let stream = &manifest.execution_stream;
    let provider = stream.provider_id.as_str();
    let execution = &manifest.tables.execution_rows;
    let columns: Vec<_> = execution
        .ordered_fields
        .iter()
        .map(|field| &field.name)
        .collect();
    let mut sources = vec![json!({"source_id":"market_data","uri":provider,"join_mode":"primary"})];
    for reference in &manifest.reference_streams {
        if let ReferenceSource::ProviderBars {
            provider_id,
            symbol,
        } = &reference.source
        {
            sources.push(json!({"source_id":reference.feature_id,"uri":format!("{provider_id}:{symbol}"),"join_mode":"sealed_reference"}));
        } else if let ReferenceSource::LocalFile { path, .. } = &reference.source {
            sources.push(json!({"source_id":reference.feature_id,"uri":path,"join_mode":"sealed_reference"}));
        }
    }
    let health = json!({
        "schema_version":"1.0","contract_id":"lo2cin4bt-app-dataloader-health-v1",
        "run_id":run_id,"source_list":sources,
        "primary_source":"market_data","missing_ratio":0.0,"audit_available":false,"fill_ratio":null,
        "stale_ratio":null,"max_age_bars":null,"join_mode":"primary","calendar_id":stream.calendar_id,
        "source_audit_id":null,"warnings":[],"errors":[]
    });
    let bundle_file = format!("{}/manifest.json", manifest.bundle_id);
    let execution_file = format!("{}/{}", manifest.bundle_id, execution.path);
    let physical = publication.join(&manifest.bundle_id);
    let manifest_hash = file_hash(&physical.join("manifest.json"))?;
    let execution_hash = file_hash(&physical.join(&execution.path))?;
    let health_hash = format!(
        "sha256:{:x}",
        Sha256::digest(serde_json::to_vec(&health).map_err(err)?)
    );
    let local = matches!(provider, "csv" | "parquet");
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
    let mut linked = vec![
        json!({"artifact_type":"dataloader_health","path":"dataloader_health.json","content_hash":health_hash,"status":"recorded"}),
        json!({"artifact_type":"market_data_bundle_manifest","path":bundle_file,"content_hash":manifest_hash,"status":"recorded"}),
    ];
    for table in linked_tables(manifest) {
        let relative = Path::new(&table.path);
        linked.push(json!({"artifact_type":table.role,
            "path":format!("{}/{}",manifest.bundle_id,table.path),
            "content_hash":file_hash(&physical.join(relative))?,"status":"recorded"}));
    }
    let mut lineage = json!({
        "schema_version":"1.0","contract_id":"lo2cin4bt-app-data-lineage-manifest-v1",
        "run_id":run_id,"module":module,"generated_at":Utc::now().to_rfc3339(),
        "lineage_status":"partial","coverage_level":"run","config":{},
        "input_sources":[{
            "source_id":"market_data","source_type": if local {"file"} else {"provider"},
            "provider":provider,"uri_or_path":provider,"symbols":stream.symbols,"timezone":stream.timezone,
            "calendar_id":stream.calendar_id,"adjustment_policy":stream.price_basis,
            "requested_start":window.0,"requested_end":window.1,"actual_start":null,"actual_end":null,
            "external_execution_stream_id":stream.stream_id,"external_execution_bar_spec":bar_spec,
            "decision_stream_id":null,"decision_bar_spec":null,
            "content_hash":execution_hash,"path_hash":null,"identity_hash":identity_hash
        }],
        "consumed_data_snapshot":{"schema_version":"consumed_data_snapshot.v1","status":"captured",
            "path":execution_file,"format":"parquet","content_hash":execution_hash,"row_count":execution.row_count,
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
        "linked_artifacts":linked,
        "windows":[],"derived_from_artifacts":[]
    });
    if let Some(pin) = reuse {
        lineage["transformations"][0]["details"]["sealed_bundle_reuse"] = json!(pin);
    }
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
