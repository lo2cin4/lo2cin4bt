use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ProjectionMask};
use serde_json::{json, Value};
use sha2::Digest;

use super::{
    checkpoint, display, error, measure, read_json, string, write_json, CandidateArtifacts,
};
use crate::perpetual_equity_report::ValuationRow;

#[cfg(test)]
mod explicit_calendar;
#[cfg(test)]
mod golden;

pub(super) fn table(
    path: &Path,
    names: &[&str],
    canceled: &dyn Fn() -> bool,
) -> Result<Vec<Value>, String> {
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).map_err(error)?)
            .map_err(error)?;
    if reader.metadata().file_metadata().num_rows() > 250_000 {
        return Err("Cash report input exceeds row budget".into());
    }
    let selection = names
        .iter()
        .map(|name| reader.schema().index_of(name).map_err(error))
        .collect::<Result<Vec<_>, _>>()?;
    let mask = ProjectionMask::roots(reader.parquet_schema(), selection);
    let mut rows = Vec::new();
    for batch in reader
        .with_projection(mask)
        .with_batch_size(512)
        .build()
        .map_err(error)?
    {
        checkpoint(canceled)?;
        let batch = batch.map_err(error)?;
        for index in 0..batch.num_rows() {
            let row = names
                .iter()
                .map(|&name| {
                    let array = batch
                        .column_by_name(name)
                        .ok_or("Cash report column missing")?;
                    Ok((
                        name.to_owned(),
                        crate::detail::detail_arrow_value(array.as_ref(), index)?,
                    ))
                })
                .collect::<Result<serde_json::Map<_, _>, String>>()?;
            rows.push(Value::Object(row));
        }
    }
    Ok(rows)
}

pub(super) fn nanos(value: &Value) -> Result<String, String> {
    chrono::DateTime::parse_from_rfc3339(string(value)?)
        .map_err(error)?
        .timestamp_nanos_opt()
        .map(|ns| ns.to_string())
        .ok_or_else(|| "Cash report time exceeds nanosecond range".into())
}

pub(super) fn valuations(
    result: &Value,
    canceled: &dyn Fn() -> bool,
) -> Result<Vec<ValuationRow>, String> {
    let perf = &result["cash_performance"];
    let curve = table(
        Path::new(string(&perf["equity_curve"]["path"])?),
        &["Time", "Session_label", "Backtest_id"],
        canceled,
    )?;
    let nav = table(
        Path::new(string(
            &result["cash_valuation_result"]["artifacts"]["valuation_series"]["path"],
        )?),
        &["event_time_ns", "nav_atoms"],
        canceled,
    )?;
    if curve.len() != nav.len() + 1
        || curve
            .iter()
            .any(|row| row["Backtest_id"] != perf["candidate_id"])
    {
        return Err("Cash report valuation count or identity differs".into());
    }
    let mut rows = vec![ValuationRow {
        observation_time_ns: nanos(&curve[0]["Time"])?,
        session_label: string(&curve[0]["Session_label"])?.into(),
        opening_equity_anchor: true,
        equity_atoms: string(&perf["opening_cash_atoms"])?.into(),
    }];
    for (point, mark) in curve.iter().skip(1).zip(nav) {
        let time = nanos(&point["Time"])?;
        if mark["event_time_ns"] != time {
            return Err("Cash report valuation clock differs from native curve".into());
        }
        rows.push(ValuationRow {
            observation_time_ns: time,
            session_label: string(&point["Session_label"])?.into(),
            opening_equity_anchor: false,
            equity_atoms: string(&mark["nav_atoms"])?.into(),
        });
    }
    Ok(rows)
}

fn fields(row: &Value, keys: &[&str]) -> Value {
    Value::Object(
        keys.iter()
            .filter_map(|key| row.get(*key).map(|value| ((*key).into(), value.clone())))
            .collect(),
    )
}

struct Sources<'a> {
    snapshot: &'a Path,
    refs: Vec<String>,
    hashes: Vec<String>,
    canceled: &'a dyn Fn() -> bool,
}

impl Sources<'_> {
    fn add(&mut self, path: &Path) -> Result<String, String> {
        self.add_from(path, self.snapshot, "")
    }

    fn add_from(&mut self, path: &Path, owner: &Path, prefix: &str) -> Result<String, String> {
        let relative = path
            .strip_prefix(owner)
            .map_err(error)?
            .to_string_lossy()
            .replace('\\', "/");
        let relative = format!("{prefix}{relative}");
        let (_, hash) = measure(path, self.canceled)?;
        if !self.refs.contains(&relative) {
            self.refs.push(relative);
            self.hashes.push(hash.clone());
        }
        Ok(hash)
    }
}

fn partition_projection(
    path: &Path,
    candidate: &str,
    canceled: &dyn Fn() -> bool,
) -> Result<(Vec<Value>, Vec<Value>), String> {
    let mut cycles = Vec::new();
    let mut fills = Vec::new();
    let mut ids = BTreeSet::new();
    for (index, row) in table(
        path,
        &[
            "Backtest_id",
            "record_order",
            "record_kind",
            "projection_json",
        ],
        canceled,
    )?
    .into_iter()
    .enumerate()
    {
        if row["Backtest_id"] != candidate || row["record_order"] != index + 1 {
            return Err("Cash projection record owner or order differs".into());
        }
        let mut value: Value =
            serde_json::from_str(string(&row["projection_json"])?).map_err(error)?;
        match row["record_kind"].as_str() {
            Some("fill") => {
                if !ids.insert(string(&value["fill_id"])?.to_owned()) {
                    return Err("Cash projection contains duplicate fills".into());
                }
                value["record_order"] = row["record_order"].clone();
                fills.push(value);
            }
            Some("open_cycle" | "completed_cycle") => cycles.push(value),
            _ => {}
        }
    }
    Ok((cycles, fills))
}

fn financial_evidence(
    path: &Path,
    fills: &mut [Value],
    canceled: &dyn Fn() -> bool,
) -> Result<Vec<Value>, String> {
    let mut splits = Vec::new();
    let mut by_id = fills
        .iter_mut()
        .map(|row| Ok((string(&row["fill_id"])?.to_owned(), row)))
        .collect::<Result<BTreeMap<_, _>, String>>()?;
    for row in table(
        path,
        &[
            "event_order",
            "event_kind",
            "stable_event_id",
            "canonical_payload",
        ],
        canceled,
    )? {
        let value: Value =
            serde_json::from_str(string(&row["canonical_payload"])?).map_err(error)?;
        if value["event_id"] != row["stable_event_id"] || value["event_kind"] != row["event_kind"] {
            return Err("Cash financial event identity differs".into());
        }
        if row["event_kind"] == "fill" {
            let fill = by_id
                .remove(string(&value["fill_id"])?)
                .ok_or("Cash financial fill projection is missing")?;
            for (projected, canonical) in [
                ("event_id", "event_id"),
                ("instrument", "instrument"),
                ("order_id", "order_id"),
                ("event_time_ns", "effective_time_decimal"),
                ("sequence_decimal", "sequence_decimal"),
                ("side", "side"),
                ("price_atoms", "price_decimal"),
                ("quantity_atoms", "quantity_decimal"),
                ("fee_atoms", "fee_decimal"),
            ] {
                if fill[projected] != value[canonical] {
                    return Err("Cash financial fill differs from the display projection".into());
                }
            }
            fill["financial_order"] = row["event_order"].clone();
        } else if row["event_kind"] == "corporate_action"
            && value["corporate_action"]["kind"] == "split"
        {
            let mut split = fields(
                &value["corporate_action"],
                &[
                    "source_action_id",
                    "source_row_id",
                    "eligible_quantity_atoms",
                    "split_numerator",
                    "split_denominator",
                ],
            );
            split["event_id"] = row["stable_event_id"].clone();
            split["instrument"] = value["instrument"].clone();
            split["event_time_ns"] = value["effective_time_decimal"].clone();
            split["financial_order"] = row["event_order"].clone();
            splits.push(split);
        }
    }
    if !by_id.is_empty() {
        return Err("Cash projected fills lack their financial events".into());
    }
    Ok(splits)
}

pub(super) fn publish_analysis(
    saved: &mut CandidateArtifacts<'_>,
    snapshot: &Path,
    run: &str,
    result: &Value,
) -> Result<(), String> {
    let perf = &result["cash_performance"];
    let ledger = &result["cash_ledger_result"]["artifacts"];
    let series = &result["cash_valuation_result"]["artifacts"]["valuation_series"];
    let native_path = saved.path(&perf["metrics"]["Native_result_path"])?;
    let report = &result["cash_native_validation"];
    let mut equity_sources = Sources {
        snapshot,
        refs: Vec::new(),
        hashes: Vec::new(),
        canceled: saved.canceled,
    };
    let mut trade_sources = Sources {
        snapshot,
        refs: Vec::new(),
        hashes: Vec::new(),
        canceled: saved.canceled,
    };
    let canonical = snapshot.join("canonical_result_bundle.json");
    equity_sources.add(&canonical)?;
    trade_sources.add(&canonical)?;
    for path in [
        native_path.clone(),
        saved.path(&perf["equity_curve"]["path"])?,
        native_path.with_file_name("cash_valuation_result.v1.json"),
        native_path.with_file_name("cash_valuation_result.v1.manifest.json"),
        saved.path(&series["path"])?,
        saved.path(&series["manifest_path"])?,
    ] {
        equity_sources.add(&path)?;
    }
    let mut trade_input = Value::Null;
    let mut percentage = Value::Null;
    let mut reason = "native_cycle_projection_not_generated";
    let mut intervals = json!({"source_hash":null,"intervals":null,"unavailable_reason":reason});
    if let Some(projection) = ledger
        .get("execution_projection")
        .filter(|value| value.is_object())
    {
        let projection_path = saved.path(&projection["path"])?;
        let manifest = saved.path(&projection["manifest_path"])?;
        let financial = saved.path(&ledger["financial_events"]["path"])?;
        let projection_hash = trade_sources.add(&projection_path)?;
        trade_sources.add(&manifest)?;
        let financial_hash = trade_sources.add(&financial)?;
        let (cycles, mut fills) = partition_projection(&projection_path, saved.id, saved.canceled)?;
        if report["table_row_counts"]["fill_lineage"] != fills.len() {
            return Err("Cash analysis fill count differs".into());
        }
        let trade_summary = &read_json(&manifest)?["trade_summary"];
        if !cycles.is_empty() {
            let splits = financial_evidence(&financial, &mut fills, saved.canceled)?;
            let cycle_stats: Vec<_> = cycles
                .iter()
                .map(|row| fields(row, &["completed", "net_realized_atoms"]))
                .collect();
            percentage = json!({"source_hashes":{"cycles":projection_hash,"fills":projection_hash,"financial":financial_hash},
                "cycles":cycles,"fills":fills,"fill_row_count":fills.len(),"splits":splits});
            trade_input = json!({"run_id":run,"candidate_id":saved.id,"source_hash":projection_hash,"currency":perf["currency"],
                "money_scale":perf["money_scale"],"cycles":cycle_stats,
                "expected_summary":fields(trade_summary, &["completed_count","winning_count","completed_net_realized_atoms"])});
        } else {
            reason = "empty_cycle_population_not_attested";
        }
        if !cycles.is_empty()
            || fills.is_empty()
                && trade_summary["available"] == true
                && trade_summary["open_count"] == 0
                && trade_summary["completed_count"] == 0
        {
            let rows: Vec<_> = cycles
                .iter()
                .map(|row| {
                    fields(
                        row,
                        &[
                            "instrument",
                            "cycle_id",
                            "entry_time_ns",
                            "exit_time_ns",
                            "completed",
                        ],
                    )
                })
                .collect();
            intervals =
                json!({"source_hash":projection_hash,"intervals":rows,"unavailable_reason":null});
        }
        for (reference, hash) in trade_sources.refs.iter().zip(&trade_sources.hashes) {
            if !equity_sources.refs.contains(reference) {
                equity_sources.refs.push(reference.clone());
                equity_sources.hashes.push(hash.clone());
            }
        }
    }
    let valuations = valuations(result, saved.canceled)?;
    let payload = json!({"equity":{"run_id":run,"candidate_id":saved.id,
        "source_hash":format!("sha256:{}",string(&series["sha256"])?),"currency":perf["currency"],"money_scale":perf["money_scale"],
        "score_window":{"start_time_ns":valuations[0].observation_time_ns,"end_time_ns":valuations.last().unwrap().observation_time_ns},
        "valuations":valuations,"position_intervals":intervals},"trade":trade_input,"percentage_evidence":percentage});
    let projection =
        crate::cash_analysis::project(serde_json::from_value(payload).map_err(error)?)?;
    let mut response = json!({"schema_version":"cash_analysis.v1","run_id":run,"candidate_id":saved.id,
        "request_hash":perf["request_hash"],"native_result_hash":report["result_hash"],"source_bundle_id":perf["source_bundle_id"],
        "source_content_hash":perf["source_content_hash"],"result_type":"cash_ledger_only","performance_claims":false,
        "equity":projection.equity,"trade":projection.trade,
        "source_hashes":{"equity":equity_sources.hashes,"trade":trade_sources.hashes},
        "artifact_source_refs":{"equity":equity_sources.refs,"trade":trade_sources.refs}});
    if response["trade"].is_null() {
        response["trade"] =
            json!({"schema_version":"cash_trade_report.v1","available":false,"reason":reason});
    }
    publish_view(saved, &native_path, "cash_analysis", &response)?;
    for name in ["equity", "trade"] {
        response[name] = fields(
            &response[name],
            &[
                "schema_version",
                "available",
                "reason",
                "run_id",
                "candidate_id",
                "scope",
                "source_hash",
                "currency",
                "money_scale",
                "valuation_row_count",
                "cycle_row_count",
                "statistics",
                "exposure",
                "cycle_metrics",
                "percentage_analysis",
            ],
        );
    }
    response["delivery_view"] = json!("summary");
    publish_view(saved, &native_path, "cash_analysis_summary", &response)?;
    Ok(())
}

pub(super) fn publish_view(
    saved: &mut CandidateArtifacts<'_>,
    native: &Path,
    name: &str,
    value: &Value,
) -> Result<(), String> {
    let path = native.with_file_name(format!("{name}.json"));
    write_json(&path, value)?;
    saved.record(&path, name)?;
    Ok(())
}

pub(super) fn publish_market_views(
    saved: &mut CandidateArtifacts<'_>,
    input: &super::PublishInput<'_>,
    manifest: &Value,
    request: &Value,
    result: &Value,
) -> Result<(), String> {
    let perf = &result["cash_performance"];
    let native = saved.path(&perf["metrics"]["Native_result_path"])?;
    let bundle = input
        .manifest_path
        .parent()
        .ok_or("Cash market-data root missing")?;
    let run = &input.submission.run_id;
    let data = &request["data_requirements"];
    let references = manifest["reference_streams"]
        .as_array()
        .ok_or("Missing cash references")?;
    let selected = if let Some(symbol) = data["benchmark"]["symbol"].as_str() {
        references.iter().find(|feature| {
            feature["source"]["symbol"] == symbol
                && feature["feature_id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("benchmark_"))
        })
    } else {
        references.first()
    };
    let reference = if let Some(feature) = selected {
        let id = string(&feature["feature_id"])?;
        let spec = &manifest["tables"]["reference_rows"][id];
        let path = super::fenced(bundle, Path::new(string(&spec["path"])?))?;
        let references = table(&path, &["value","event_timestamp","available_timestamp","source_session_label"], saved.canceled)?
            .into_iter().map(|row| Ok(json!({"value":row["value"],"source_session_label":row["source_session_label"],
                "event_time_ns":nanos(&row["event_timestamp"])?,"available_time_ns":nanos(&row["available_timestamp"])?})))
            .collect::<Result<Vec<_>, String>>()?;
        let age = crate::engine_request::parse_external_feature_max_age_ns(string(
            &feature["availability_identity"]["max_age"],
        )?)
        .map_err(error)?;
        let hash = |path: &Path| measure(path, saved.canceled).map(|(_, hash)| hash);
        let payload = json!({"run_id":run,"candidate_id":saved.id,"feature_id":id,
            "provider":feature["source"]["provider_id"],"symbol":feature["source"]["symbol"],
            "reference_source_hash":hash(&path)?,"valuation_source_hash":result["cash_valuation_result"]["artifacts"]["valuation_series"]["sha256"],
            "max_age_ns":age.to_string(),"valuations":valuations(result, saved.canceled)?,"references":references});
        serde_json::to_value(
            crate::market_price_reference::project_market_price_reference(
                serde_json::from_value(payload).map_err(error)?,
            )?,
        )
        .map_err(error)?
    } else {
        json!({"schema_version":"market_price_reference.v1","run_id":run,"candidate_id":saved.id,
            "available":false,"tradable":false,"reason":"market_price_reference_not_configured","display_points":[]})
    };
    publish_view(saved, &native, "cash_market_price_reference", &reference)?;
    publish_price_views(saved, input, manifest, request, result, &native)
}

fn publish_price_views(
    saved: &mut CandidateArtifacts<'_>,
    input: &super::PublishInput<'_>,
    manifest: &Value,
    request: &Value,
    result: &Value,
    native: &Path,
) -> Result<(), String> {
    let bundle = input
        .manifest_path
        .parent()
        .ok_or("Cash market-data root missing")?;
    let valuation = &result["cash_valuation_result"];
    let stock = &manifest["tables"]["stock_basis_action_evidence"];
    let evidence = &manifest["tables"]["cash_execution_evidence"];
    let execution = &manifest["tables"]["execution_rows"];
    let source_path = super::fenced(bundle, Path::new(string(&execution["path"])?))?;
    let rows = table(
        &source_path,
        &[
            "source_row_id",
            "symbol",
            "session_label",
            "event_timestamp",
            "open",
            "high",
            "low",
            "close",
        ],
        saved.canceled,
    )?;
    let mut sources = Sources {
        snapshot: input.snapshot,
        refs: Vec::new(),
        hashes: Vec::new(),
        canceled: saved.canceled,
    };
    let (owner, prefix) = if let Some((parent, snapshot)) = input.parent {
        (snapshot, format!("wfa-parent:{parent}/"))
    } else {
        (input.snapshot, String::new())
    };
    sources.add_from(input.manifest_path, owner, &prefix)?;
    sources.add_from(&source_path, owner, &prefix)?;
    let stock = if stock.is_object() {
        let path = super::fenced(bundle, Path::new(string(&stock["path"])?))?;
        sources.add_from(&path, owner, &prefix)?;
        Some(
            crate::market_data_kernel::read_stock_basis_rows_with_cancellation(
                &path,
                saved.canceled,
            )?,
        )
    } else {
        None
    };
    sources.add_from(&super::fenced(
        bundle,
        Path::new(string(&evidence["path"])?),
    )?, owner, &prefix)?;
    let refs = &result["cash_ledger_result"]["artifacts"];
    let financial = saved.path(&refs["financial_events"]["path"])?;
    sources.add(&financial)?;
    sources.add(&saved.path(&refs["fill_lineage"]["path"])?)?;
    sources.add(&saved.path(&refs["fill_lineage"]["manifest_path"])?)?;
    let fills = table(
        &financial,
        &["event_kind", "canonical_payload"],
        saved.canceled,
    )?
    .into_iter()
    .filter(|row| row["event_kind"] == "fill")
    .map(|row| serde_json::from_str::<Value>(string(&row["canonical_payload"])?).map_err(error))
    .collect::<Result<Vec<_>, _>>()?;
    if result["cash_native_validation"]["table_row_counts"]["fill_lineage"] != fills.len() {
        return Err("Cash price display fill count differs".into());
    }
    let instruments = &request["data_requirements"]["symbols"];
    let first = string(&valuation["window_start"])?;
    let last = string(&valuation["window_end"])?;
    let capability = &request["simulation"]["cash_quantity_capability"];
    let hashes: Vec<_> = sources
        .hashes
        .iter()
        .map(|hash| hash.trim_start_matches("sha256:"))
        .collect();
    for symbol in instruments
        .as_array()
        .ok_or("Missing cash chart instruments")?
    {
        let symbol = string(symbol)?;
        let policy = &capability["stock_price_basis_policy"];
        let (bars, count) = if crate::market_data_kernel::stock_share_units::restores(policy) {
            let price_source = crate::plot::project_cash_price_source_with_cancellation(
                serde_json::from_value(json!({"manifest":manifest,"bundle_root":display(bundle),"request":request,
                    "request_hash":request["request_hash"],"source_content_hash":valuation["source_content_hash"],
                    "symbol":symbol,"window_start":first,"window_end":last})).map_err(error)?, saved.canceled)?;
            (
                serde_json::from_value(price_source["bars"].clone()).map_err(error)?,
                price_source["original_bar_count"]
                    .as_u64()
                    .ok_or("Missing restored price count")?,
            )
        } else {
            let mut bars = Vec::new();
            for row in &rows {
                let session = string(&row["session_label"])?;
                if row["symbol"] != symbol || session < first || session > last {
                    continue;
                }
                let stamp = nanos(&row["event_timestamp"])?;
                let quote = if let Some(stock) = &stock {
                    let row = stock
                        .get(string(&row["source_row_id"])?)
                        .ok_or("Yahoo raw price evidence is missing")?;
                    [
                        row.quote_open,
                        row.quote_high,
                        row.quote_low,
                        row.quote_close,
                    ]
                } else {
                    ["open", "high", "low", "close"]
                        .map(|key| row[key].as_f64().unwrap_or(f64::NAN))
                };
                bars.push(crate::plot::PriceChartBar {
                    start_time_ns: stamp.clone(),
                    end_time_ns: stamp,
                    open: quote[0],
                    high: quote[1],
                    low: quote[2],
                    close: quote[3],
                    source_row_count: 1,
                });
            }
            let count = bars.len();
            let step = count.div_ceil(crate::plot::MAX_PRICE_CHART_BARS).max(1);
            let displayed = bars
                .chunks(step)
                .map(|chunk| crate::plot::PriceChartBar {
                    start_time_ns: chunk[0].start_time_ns.clone(),
                    end_time_ns: chunk.last().unwrap().end_time_ns.clone(),
                    open: chunk[0].open,
                    high: chunk
                        .iter()
                        .map(|bar| bar.high)
                        .fold(f64::NEG_INFINITY, f64::max),
                    low: chunk
                        .iter()
                        .map(|bar| bar.low)
                        .fold(f64::INFINITY, f64::min),
                    close: chunk.last().unwrap().close,
                    source_row_count: chunk.len() as u64,
                })
                .collect::<Vec<_>>();
            (displayed, count as u64)
        };
        let mut markers = fills.iter().filter(|fill| fill["instrument"] == symbol)
            .map(|fill| json!({"fill_id":fill["fill_id"],"event_time_ns":fill["effective_time_decimal"],
                "price_atoms":fill["price_decimal"],"side":fill["side"],"order_id":fill["order_id"]})).collect::<Vec<_>>();
        let fill_count = markers.len();
        let limit = crate::plot::MAX_PRICE_CHART_MARKERS;
        if fill_count > limit {
            markers = (0..limit)
                .map(|index| markers[index * (fill_count - 1) / (limit - 1)].clone())
                .collect();
        }
        let payload = json!({"run_id":input.submission.run_id,"chart_type":"cash_spot_price","title":symbol,"x_axis":"UTC",
            "y_axis":format!("Raw tradable price ({})",string(&valuation["currency"])?),"generated_at":input.created_at,
            "source_hashes":hashes,"artifact_source_refs":sources.refs,
            "price_chart":{"candidate_id":saved.id,"instrument":symbol,"price_scale":capability["price_scale"],
                "source":{"bundle_id":valuation["source_bundle_id"],"content_hash":valuation["source_content_hash"]},
                "original_bar_count":count,"displayed_bar_count":bars.len(),"original_fill_count":fill_count,
                "displayed_fill_count":markers.len(),"display_mode":"aggregated_bars_native_fills","bars":bars,"markers":markers},
            "series":[{"series_id":saved.id,"label":symbol,"x":bars.iter().map(|bar| &bar.end_time_ns).collect::<Vec<_>>(),
                "y":bars.iter().map(|bar| bar.close).collect::<Vec<_>>()}]});
        let mut response = serde_json::to_value(
            crate::plot::project_plot_bundle(serde_json::from_value(payload).map_err(error)?)
                .map_err(error)?,
        )
        .map_err(error)?;
        response["instruments"] = instruments.clone();
        let key = format!(
            "cash_price_chart_{:x}",
            sha2::Sha256::digest(symbol.as_bytes())
        );
        publish_view(saved, native, &key, &response)?;
    }
    Ok(())
}
