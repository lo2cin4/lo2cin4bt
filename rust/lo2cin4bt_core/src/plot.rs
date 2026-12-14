use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use thiserror::Error;

pub const PLOT_BUNDLE_SCHEMA_VERSION: &str = "plot_bundle.v1";
pub const MAX_PRICE_CHART_BARS: usize = 2_000;
pub const MAX_PRICE_CHART_MARKERS: usize = 6_000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CashPriceSourceInput {
    pub manifest: crate::market_data_kernel::MarketDataBundleV3,
    pub bundle_root: String,
    pub request: crate::engine_request::EngineRequestV2,
    pub request_hash: String,
    pub source_content_hash: String,
    pub symbol: String,
    pub window_start: String,
    pub window_end: String,
}

fn cash_price_source_binding(bundle: &str, hash: &str, expected: &str,
    policy: &serde_json::Value, sealed_policy: &serde_json::Value) -> Result<(), String> {
    if hash != expected || bundle != format!("mdbv3-sha256-{expected}") || policy != sealed_policy {
        return Err("cash price source identity/policy differs".into());
    }
    crate::market_data_kernel::stock_share_units::validate_policy(policy)
}

fn restored_price_bars(rows: &std::collections::BTreeMap<String, crate::market_data_kernel::StockBasisRow>,
    policy: &serde_json::Value, scales: &crate::cash_quantity::ScaleSpec,
    observations: &[(String, String, i64)], start: &str, end: &str) -> Result<Vec<PriceChartBar>, String> {
    // Same full-source transformation and price grid used by the cash runtime.
    // In particular, basis-tail split events are included before windowing.
    let restored = crate::market_data_kernel::stock_share_units::financial_rows(rows, policy, scales)?;
    let mut bars = Vec::new();
    for (id, session, time) in observations {
        if session.as_str() < start || session.as_str() > end { continue; }
        let row = restored.get(id).ok_or("restored execution source missing")?;
        if row.scope != "execution_parent" || row.session_label != *session {
            return Err("restored execution identity differs".into());
        }
        bars.push(PriceChartBar { start_time_ns: time.to_string(), end_time_ns: time.to_string(),
            open: row.quote_open, high: row.quote_high, low: row.quote_low, close: row.quote_close, source_row_count: 1 });
    }
    bars.sort_by_key(|bar| bar.start_time_ns.parse::<i64>().unwrap_or_default());
    if bars.is_empty() || bars.windows(2).any(|pair| pair[0].start_time_ns == pair[1].start_time_ns) {
        return Err("restored price observations empty/duplicated".into());
    }
    Ok(aggregate_price_bars(&bars))
}

pub(crate) fn aggregate_price_bars(bars: &[PriceChartBar]) -> Vec<PriceChartBar> {
    let size = bars.len().div_ceil(MAX_PRICE_CHART_BARS).max(1);
    bars.chunks(size).map(|group| PriceChartBar {
        start_time_ns: group[0].start_time_ns.clone(), end_time_ns: group.last().unwrap().end_time_ns.clone(),
        open: group[0].open, high: group.iter().map(|row| row.high).fold(f64::NEG_INFINITY, f64::max),
        low: group.iter().map(|row| row.low).fold(f64::INFINITY, f64::min),
        close: group.last().unwrap().close, source_row_count: group.len() as u64,
    }).collect()
}

pub fn project_cash_price_source(input: CashPriceSourceInput) -> Result<serde_json::Value, String> {
    project_cash_price_source_with_cancellation(input, &|| false)
}

pub(crate) fn project_cash_price_source_with_cancellation(input: CashPriceSourceInput, canceled: &dyn Fn() -> bool) -> Result<serde_json::Value, String> {
    use arrow_array::{Array, Int64Array, StringArray, TimestampNanosecondArray};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::{collections::BTreeMap, fs::File, path::Path};
    use serde_json::json;
    if canceled() { return Err("canceled".into()); }
    let request = &input.request;
    if request.request_hash != input.request_hash || request.computed_hash().map_err(|e| e.to_string())? != input.request_hash
        || !request.data_requirements.symbols.contains(&input.symbol) {
        return Err("cash price bound request differs".into());
    }
    let capability = request.simulation.cash_quantity_capability.as_ref().ok_or("cash capability missing")?;
    let mut effective = capability.clone();
    if let Some(overrides) = capability["instrument_policies"][&input.symbol].as_object() {
        for (key, value) in overrides { effective.as_object_mut().ok_or("cash capability invalid")?.insert(key.clone(), value.clone()); }
    }
    let policy = &effective["stock_price_basis_policy"];
    let manifest = &input.manifest;
    let stock = manifest.tables.stock_basis_action_evidence.as_ref().ok_or("stock source missing")?;
    if stock.row_count > 250_000 || manifest.tables.execution_rows.row_count > 250_000
        || manifest.tables.cash_execution_evidence.as_ref().is_none_or(|spec| spec.row_count > 250_000) {
        return Err("cash price source row budget exceeded".into());
    }
    cash_price_source_binding(&manifest.bundle_id, &manifest.seal.content_hash, &input.source_content_hash,
        policy, stock.stock_price_basis_policy.as_ref().ok_or("sealed stock policy missing")?)?;
    if manifest.tables.cash_execution_evidence.as_ref().and_then(|spec| spec.stock_price_basis_policy.as_ref()) != Some(policy)
        || !manifest.execution_stream.symbols.contains(&input.symbol) || input.window_start > input.window_end
        || request.data_requirements.start_date.as_ref().and_then(|date| date.get(..10)).is_some_and(|date| input.window_start.as_str() < date)
        || request.data_requirements.end_date.as_ref().and_then(|date| date.get(..10)).is_some_and(|date| input.window_end.as_str() > date) {
        return Err("cash price sealed policy/window differs".into());
    }
    let number = |name: &str| -> Result<i64, String> {
        effective[name].as_i64().or_else(|| effective[name].as_str().and_then(|v| v.parse().ok()))
            .ok_or_else(|| format!("cash price scale {name} missing"))
    };
    let scales = crate::cash_quantity::ScaleSpec {
        money_scale: number("money_scale")?.try_into().map_err(|_| "money scale invalid")?,
        price_scale: number("price_scale")?.try_into().map_err(|_| "price scale invalid")?,
        quantity_scale: number("quantity_scale")?.try_into().map_err(|_| "quantity scale invalid")?,
        money_increment: number("money_increment")?, price_increment: number("price_increment")?, quantity_increment: number("quantity_increment")?,
    };
    scales.validate().map_err(|e| e.to_string())?;
    let replay = crate::market_data_kernel::replay_market_data_bundle_v3_with_cancellation(crate::market_data_kernel::MarketDataBundleV3ReplayInput {
        manifest: manifest.clone(), bundle_root: input.bundle_root.clone(), batch_rows: 200,
    }, canceled)?;
    if replay.content_hash != input.source_content_hash || replay.status != "pass" { return Err("cash price replay differs".into()); }
    let root = Path::new(&input.bundle_root);
    let cash_spec = manifest.tables.cash_execution_evidence.as_ref().ok_or("cash source missing")?;
    let cash_reader = ParquetRecordBatchReaderBuilder::try_new(File::open(root.join(&cash_spec.path)).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?.with_batch_size(200).build().map_err(|e| e.to_string())?;
    crate::market_data_kernel::for_each_cancellable_batch(cash_reader, canceled, |batch| {
        let symbols = batch.column_by_name("symbol").and_then(|a| a.as_any().downcast_ref::<StringArray>()).ok_or("cash source symbol missing")?;
        for (name, expected) in [("price_scale", i64::from(scales.price_scale)), ("price_increment", scales.price_increment)] {
            let values = batch.column_by_name(name).and_then(|a| a.as_any().downcast_ref::<Int64Array>()).ok_or("cash source scale missing")?;
            if (0..batch.num_rows()).any(|i| symbols.value(i) == input.symbol && (values.is_null(i) || values.value(i) != expected)) {
                return Err("cash price native/sealed scale differs".into());
            }
        }
        Ok(())
    })?;
    let rows = crate::market_data_kernel::read_stock_basis_rows_with_cancellation(&root.join(&stock.path), canceled)?.into_iter()
        .filter(|(_, row)| row.symbol == input.symbol).collect::<BTreeMap<_, _>>();
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(root.join(&manifest.tables.execution_rows.path)).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?.with_batch_size(200).build().map_err(|e| e.to_string())?;
    let mut observations = Vec::new();
    crate::market_data_kernel::for_each_cancellable_batch(reader, canceled, |batch| {
        let text = |name: &str, index: usize| -> Result<&str, String> {
            batch.column_by_name(name).and_then(|a| a.as_any().downcast_ref::<StringArray>())
                .filter(|a| !a.is_null(index)).map(|a| a.value(index)).ok_or_else(|| format!("cash price source {name} missing"))
        };
        let times = batch.column_by_name("event_timestamp").and_then(|a| a.as_any().downcast_ref::<TimestampNanosecondArray>()).ok_or("cash price event time missing")?;
        for i in 0..batch.num_rows() {
            if text("symbol", i)? == input.symbol {
                if times.is_null(i) { return Err("cash price event time null".into()); }
                observations.push((text("source_row_id", i)?.into(), text("session_label", i)?.into(), times.value(i)));
            }
        }
        Ok(())
    })?;
    if canceled() { return Err("canceled".into()); }
    let bars = restored_price_bars(&rows, policy, &scales, &observations, &input.window_start, &input.window_end)?;
    if canceled() { return Err("canceled".into()); }
    Ok(json!({"schema_version":"cash_price_source.v1", "request_hash":input.request_hash,
        "source_bundle_id":manifest.bundle_id,"source_content_hash":input.source_content_hash,
        "symbol":input.symbol,"window_start":input.window_start,"window_end":input.window_end,
        "price_scale":scales.price_scale,"price_increment":scales.price_increment,
        "original_bar_count":bars.iter().map(|b|b.source_row_count).sum::<u64>(),"bars":bars}))
}

/// Display projection only. The caller binds sealed source and native fills;
/// this contract never derives trades, returns or account values.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PriceChart {
    pub candidate_id: String,
    pub instrument: String,
    pub price_scale: u32,
    pub source: PriceChartSource,
    pub original_bar_count: u64,
    pub displayed_bar_count: u64,
    pub original_fill_count: u64,
    pub displayed_fill_count: u64,
    pub display_mode: String,
    pub bars: Vec<PriceChartBar>,
    pub markers: Vec<PriceChartMarker>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PriceChartSource {
    pub bundle_id: String,
    pub content_hash: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PriceChartBar {
    pub start_time_ns: String,
    pub end_time_ns: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub source_row_count: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PriceChartMarker {
    pub fill_id: String,
    pub event_time_ns: String,
    pub price_atoms: String,
    pub side: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cycle_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_cycle_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_cycle_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlotProjectionInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price_chart: Option<PriceChart>,
    pub run_id: String,
    pub chart_type: String,
    pub title: String,
    pub series: Vec<PlotInputSeries>,
    pub x_axis: String,
    pub y_axis: String,
    pub source_hashes: Vec<String>,
    pub artifact_source_refs: Vec<String>,
    pub generated_at: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlotInputSeries {
    pub series_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference_id: Option<String>,
    pub label: String,
    pub x: Vec<String>,
    pub y: Vec<f64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PlotSeries {
    pub series_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference_id: Option<String>,
    pub label: String,
    pub x: Vec<String>,
    pub y: Vec<f64>,
    pub annotations: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PlotBundle {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price_chart: Option<PriceChart>,
    pub schema_version: String,
    pub contract_id: String,
    pub run_id: String,
    pub chart_type: String,
    pub title: String,
    pub series: Vec<PlotSeries>,
    pub axes: PlotAxes,
    pub legend: Vec<String>,
    pub source_hashes: Vec<String>,
    pub artifact_source_refs: Vec<String>,
    pub generated_at: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PlotAxes {
    pub x: String,
    pub y: String,
}

#[derive(Debug, Error, PartialEq)]
pub enum PlotProjectionError {
    #[error("plot projection requires chart identity, axes and non-empty x/y values")]
    MissingInput,
    #[error("plot x/y arrays must have equal lengths")]
    InvalidLength,
    #[error("plot values must be finite")]
    NonFiniteValue,
    #[error("plot projection requires valid source hashes and artifact source refs")]
    InvalidSource,
    #[error("invalid price chart identity, source, OHLC, counts or exact marker fields")]
    InvalidPriceChart,
    #[error("price chart exceeds bounded bar or marker output budget")]
    PriceChartBudgetExceeded,
}

fn exact_chart_i64(value: &str) -> Result<i64, PlotProjectionError> {
    let digits = value.strip_prefix('-').unwrap_or(value);
    if digits.is_empty() || value.len() > 20 || !digits.bytes().all(|item| item.is_ascii_digit()) {
        return Err(PlotProjectionError::InvalidPriceChart);
    }
    value
        .parse()
        .map_err(|_| PlotProjectionError::InvalidPriceChart)
}

fn validate_price_chart(chart: &PriceChart, chart_type: &str) -> Result<(), PlotProjectionError> {
    let hash = chart
        .source
        .content_hash
        .strip_prefix("sha256:")
        .unwrap_or(&chart.source.content_hash);
    if !matches!(chart_type, "perpetual_price" | "cash_spot_price")
        || chart.candidate_id.trim().is_empty()
        || chart.instrument.trim().is_empty()
        || chart.price_scale > 18
        || chart.source.bundle_id.trim().is_empty()
        || chart.display_mode.trim().is_empty()
        || hash.len() != 64
        || !hash.bytes().all(|item| item.is_ascii_hexdigit())
        || chart.bars.is_empty()
        || chart.displayed_bar_count != chart.bars.len() as u64
        || chart.displayed_fill_count != chart.markers.len() as u64
        || chart.displayed_fill_count > chart.original_fill_count
    {
        return Err(PlotProjectionError::InvalidPriceChart);
    }
    if chart.bars.len() > MAX_PRICE_CHART_BARS || chart.markers.len() > MAX_PRICE_CHART_MARKERS {
        return Err(PlotProjectionError::PriceChartBudgetExceeded);
    }
    let mut previous = None;
    let mut source_rows = 0u64;
    for bar in &chart.bars {
        let start = exact_chart_i64(&bar.start_time_ns)?;
        let end = exact_chart_i64(&bar.end_time_ns)?;
        if start > end
            || previous
                .is_some_and(|(prior_start, prior_end)| start <= prior_start || start < prior_end)
            || ![bar.open, bar.high, bar.low, bar.close]
                .iter()
                .all(|value| value.is_finite())
            || bar.high < bar.open.max(bar.close)
            || bar.low > bar.open.min(bar.close)
            || bar.high < bar.low
            || bar.source_row_count == 0
        {
            return Err(PlotProjectionError::InvalidPriceChart);
        }
        source_rows = source_rows
            .checked_add(bar.source_row_count)
            .ok_or(PlotProjectionError::InvalidPriceChart)?;
        previous = Some((start, end));
    }
    if source_rows != chart.original_bar_count {
        return Err(PlotProjectionError::InvalidPriceChart);
    }
    let mut ids = HashSet::new();
    for marker in &chart.markers {
        if marker.fill_id.trim().is_empty()
            || marker.side.trim().is_empty()
            || !ids.insert(&marker.fill_id)
            || [
                &marker.order_id,
                &marker.cycle_id,
                &marker.open_cycle_id,
                &marker.close_cycle_id,
            ]
            .iter()
            .any(|value| value.as_ref().is_some_and(|id| id.trim().is_empty()))
        {
            return Err(PlotProjectionError::InvalidPriceChart);
        }
        exact_chart_i64(&marker.event_time_ns)?;
        exact_chart_i64(&marker.price_atoms)?;
    }
    Ok(())
}

pub fn project_plot_bundle(input: PlotProjectionInput) -> Result<PlotBundle, PlotProjectionError> {
    if let Some(chart) = &input.price_chart {
        validate_price_chart(chart, &input.chart_type)?;
    }
    if input.run_id.trim().is_empty()
        || input.chart_type.trim().is_empty()
        || input.title.trim().is_empty()
        || input.x_axis.trim().is_empty()
        || input.y_axis.trim().is_empty()
        || input.series.is_empty()
    {
        return Err(PlotProjectionError::MissingInput);
    }
    if input.series.iter().any(|series| {
        series.series_id.trim().is_empty()
            || series.label.trim().is_empty()
            || series.x.is_empty()
            || series.y.is_empty()
    }) {
        return Err(PlotProjectionError::MissingInput);
    }
    if input
        .series
        .iter()
        .any(|series| series.x.len() != series.y.len())
    {
        return Err(PlotProjectionError::InvalidLength);
    }
    if input
        .series
        .iter()
        .flat_map(|series| series.y.iter())
        .any(|value| !value.is_finite())
    {
        return Err(PlotProjectionError::NonFiniteValue);
    }
    if input.source_hashes.is_empty()
        || input
            .source_hashes
            .iter()
            .any(|value| value.len() != 64 || !value.chars().all(|item| item.is_ascii_hexdigit()))
        || input.artifact_source_refs.is_empty()
    {
        return Err(PlotProjectionError::InvalidSource);
    }
    let legend = input
        .series
        .iter()
        .map(|series| series.label.clone())
        .collect();
    let series = input
        .series
        .into_iter()
        .map(|series| PlotSeries {
            series_id: series.series_id,
            reference_id: series.reference_id,
            label: series.label,
            x: series.x,
            y: series.y,
            annotations: Vec::new(),
        })
        .collect();
    Ok(PlotBundle {
        price_chart: input.price_chart,
        schema_version: PLOT_BUNDLE_SCHEMA_VERSION.to_string(),
        contract_id: "lo2cin4bt.plot_bundle.v1".to_string(),
        run_id: input.run_id,
        chart_type: input.chart_type,
        title: input.title,
        series,
        axes: PlotAxes {
            x: input.x_axis,
            y: input.y_axis,
        },
        legend,
        source_hashes: input.source_hashes,
        artifact_source_refs: input.artifact_source_refs,
        generated_at: input.generated_at,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn price_fixture() -> serde_json::Value {
        serde_json::json!({
            "run_id":"run-generic", "chart_type":"perpetual_price", "title":"Execution price",
            "series":[{"series_id":"price","label":"Close","x":["1780272000000000000"],"y":[101.0]}],
            "x_axis":"UTC", "y_axis":"Price", "source_hashes":["a".repeat(64)],
            "artifact_source_refs":["sealed/source", "native/fills"], "generated_at":"2026-10-16T00:00:00Z",
            "price_chart":{
                "candidate_id":"generic:matrix:arbitrary", "instrument":"TESTUSDT", "price_scale":8,
                "source":{"bundle_id":"sealed-generic","content_hash":"b".repeat(64)},
                "original_bar_count":2,"displayed_bar_count":1,
                "original_fill_count":1,"displayed_fill_count":1,"display_mode":"aggregated_bars_all_markers",
                "bars":[{"start_time_ns":"1780272000000000000","end_time_ns":"1780272120000000000",
                    "open":100.0,"high":102.0,"low":99.0,"close":101.0,"source_row_count":2}],
                "markers":[{"fill_id":"fill-exact:9007199254740993","event_time_ns":"1780272060000000001",
                    "price_atoms":"9007199254740993","side":"buy","order_id":"order-native",
                    "open_cycle_id":"cycle-open-native","close_cycle_id":"cycle-close-native"}]
            }
        })
    }

    #[test]
    fn cash_price_accepts_same_contract_and_rejects_unknown_type() {
        let mut fixture = price_fixture();
        fixture["chart_type"] = serde_json::json!("cash_spot_price");
        let input: PlotProjectionInput = serde_json::from_value(fixture.clone()).unwrap();
        assert_eq!(project_plot_bundle(input).unwrap().chart_type, "cash_spot_price");
        fixture["chart_type"] = serde_json::json!("unknown_cash_price");
        let input: PlotProjectionInput = serde_json::from_value(fixture).unwrap();
        assert!(project_plot_bundle(input).is_err());
    }

    #[test]
    fn perpetual_price_round_trip_preserves_exact_source_bars_and_markers() {
        let fixture = price_fixture();
        let input: PlotProjectionInput = serde_json::from_value(fixture.clone()).unwrap();
        let bundle = project_plot_bundle(input).unwrap();
        let value = serde_json::to_value(&bundle).unwrap();
        assert_eq!(value["price_chart"], fixture["price_chart"]);
        assert_eq!(value["source_hashes"], fixture["source_hashes"]);
        assert_eq!(
            value["artifact_source_refs"],
            fixture["artifact_source_refs"]
        );
        assert_eq!(value["schema_version"], "plot_bundle.v1");
        assert_eq!(value["contract_id"], "lo2cin4bt.plot_bundle.v1");
        assert_eq!(value["series"][0]["y"], fixture["series"][0]["y"]);
        let restored: PlotBundle = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(restored).unwrap(), value);
    }

    #[test]
    fn perpetual_price_rejects_invalid_contract_content() {
        for (pointer, replacement) in [
            ("/chart_type", serde_json::json!("asset_curve_compare")),
            ("/price_chart/candidate_id", serde_json::json!(" ")),
            (
                "/price_chart/source/content_hash",
                serde_json::json!("not-a-hash"),
            ),
            ("/price_chart/bars/0/high", serde_json::json!(99.0)),
            ("/price_chart/bars/0/low", serde_json::json!(101.0)),
            ("/price_chart/bars/0/source_row_count", serde_json::json!(1)),
            ("/price_chart/displayed_bar_count", serde_json::json!(2)),
            ("/price_chart/displayed_fill_count", serde_json::json!(2)),
            ("/price_chart/original_fill_count", serde_json::json!(0)),
            (
                "/price_chart/bars/0/end_time_ns",
                serde_json::json!("1780271000000000000"),
            ),
            (
                "/price_chart/markers/0/event_time_ns",
                serde_json::json!("1e9"),
            ),
            (
                "/price_chart/markers/0/price_atoms",
                serde_json::json!("1.5"),
            ),
        ] {
            let mut fixture = price_fixture();
            *fixture.pointer_mut(pointer).unwrap() = replacement;
            let input = serde_json::from_value(fixture).unwrap();
            assert!(project_plot_bundle(input).is_err(), "accepted {pointer}");
        }
    }

    #[test]
    fn perpetual_price_enforces_bounds_order_uniqueness_and_finite_values() {
        let input: PlotProjectionInput = serde_json::from_value(price_fixture()).unwrap();
        let mut invalid = input.clone();
        invalid.price_chart.as_mut().unwrap().bars[0].close = f64::NAN;
        assert_eq!(
            project_plot_bundle(invalid).unwrap_err(),
            PlotProjectionError::InvalidPriceChart
        );
        let mut invalid = input.clone();
        let chart = invalid.price_chart.as_mut().unwrap();
        chart.markers.push(chart.markers[0].clone());
        chart.original_fill_count = 2;
        chart.displayed_fill_count = 2;
        assert_eq!(
            project_plot_bundle(invalid).unwrap_err(),
            PlotProjectionError::InvalidPriceChart
        );
        let mut invalid = input.clone();
        let chart = invalid.price_chart.as_mut().unwrap();
        chart.bars.push(chart.bars[0].clone());
        chart.displayed_bar_count = 2;
        chart.original_bar_count = 4;
        assert_eq!(
            project_plot_bundle(invalid).unwrap_err(),
            PlotProjectionError::InvalidPriceChart
        );
        let mut invalid = input.clone();
        let chart = invalid.price_chart.as_mut().unwrap();
        chart.bars = vec![chart.bars[0].clone(); MAX_PRICE_CHART_BARS + 1];
        chart.displayed_bar_count = chart.bars.len() as u64;
        assert_eq!(
            project_plot_bundle(invalid).unwrap_err(),
            PlotProjectionError::PriceChartBudgetExceeded
        );
        let mut invalid = input.clone();
        let chart = invalid.price_chart.as_mut().unwrap();
        chart.markers = vec![chart.markers[0].clone(); MAX_PRICE_CHART_MARKERS + 1];
        chart.displayed_fill_count = chart.markers.len() as u64;
        chart.original_fill_count = chart.displayed_fill_count;
        assert_eq!(
            project_plot_bundle(invalid).unwrap_err(),
            PlotProjectionError::PriceChartBudgetExceeded
        );
        let mut sparse = input;
        let chart = sparse.price_chart.as_mut().unwrap();
        chart.markers.clear();
        chart.displayed_fill_count = 0;
        chart.original_fill_count = 0;
        chart.source.content_hash = format!("sha256:{}", "c".repeat(64));
        assert!(project_plot_bundle(sparse).is_ok());
    }

    #[test]
    fn legacy_json_without_price_chart_stays_unchanged() {
        let mut fixture = price_fixture();
        fixture.as_object_mut().unwrap().remove("price_chart");
        fixture["chart_type"] = serde_json::json!("asset_curve_compare");
        let input: PlotProjectionInput = serde_json::from_value(fixture.clone()).unwrap();
        assert_eq!(serde_json::to_value(&input).unwrap(), fixture);
        let bundle = project_plot_bundle(input).unwrap();
        let value = serde_json::to_value(bundle).unwrap();
        assert!(value.get("price_chart").is_none());
        let restored: PlotBundle = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(restored).unwrap(), value);
    }

    #[test]
    fn projector_preserves_strategy_and_benchmark_values() {
        let bundle = project_plot_bundle(PlotProjectionInput {
            price_chart: None,
            run_id: "run-1".to_string(),
            chart_type: "asset_curve_compare".to_string(),
            title: "Equity".to_string(),
            series: vec![
                PlotInputSeries {
                    series_id: "strategy".to_string(),
                    reference_id: None,
                    label: "Strategy".to_string(),
                    x: vec!["2024-01-02".to_string(), "2024-01-03".to_string()],
                    y: vec![100.0, 101.0],
                },
                PlotInputSeries {
                    series_id: "benchmark".to_string(),
                    reference_id: Some("benchmark:binance:BTCUSDT".to_string()),
                    label: "Buy and Hold".to_string(),
                    x: vec!["2024-01-02".to_string(), "2024-01-03".to_string()],
                    y: vec![100.0, 100.5],
                },
            ],
            x_axis: "time".to_string(),
            y_axis: "equity".to_string(),
            source_hashes: vec!["a".repeat(64)],
            artifact_source_refs: vec!["canonical.json".to_string()],
            generated_at: "2026-07-11T00:00:00Z".to_string(),
        })
        .unwrap();

        assert_eq!(bundle.schema_version, PLOT_BUNDLE_SCHEMA_VERSION);
        assert_eq!(bundle.series[0].y, vec![100.0, 101.0]);
        assert_eq!(bundle.series[1].y, vec![100.0, 100.5]);
        assert_eq!(
            bundle.series[1].reference_id.as_deref(),
            Some("benchmark:binance:BTCUSDT")
        );
    }
}

#[cfg(test)]
mod restored_cash_price_tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn restored_cash_price_uses_full_tail_and_rejects_wrong_binding() {
        let policy=json!({"schema_version":"stock_price_basis_policy.v3","provider_quote_basis":"provider_split_adjusted",
            "execution_transform":"restore_historical_share_units","source_unit_policy":"split_adjusted_prices_dividends_volume_to_asof.v1",
            "derived_price_normalization":"simulation_price_grid_half_up.v1","basis_asof":"2024-01-04T23:00:00Z"});
        let mut rows=std::collections::BTreeMap::new();
        for (date,split,scope,ohlc) in [("2024-01-02",0.0,"execution_parent",[10.0,14.0,8.0,12.0]),
            ("2024-01-03",2.0,"execution_parent",[20.0,26.0,18.0,24.0]),("2024-01-04",0.5,"basis_tail",[30.0,34.0,28.0,32.0])] {
            rows.insert(date.into(),crate::market_data_kernel::StockBasisRow {source_row_id:date.into(),symbol:"VOO".into(),
                session_label:date.into(),scope:scope.into(),quote_open:ohlc[0],quote_high:ohlc[1],quote_low:ohlc[2],quote_close:ohlc[3],
                quote_volume:100.0,adj_close:None,dividends:Some(0.0),stock_splits:Some(split),source_basis:"provider_split_adjusted".into(),basis_asof:"2024-01-04T23:00:00Z".into()});
        }
        let scales=crate::cash_quantity::ScaleSpec {money_scale:9,price_scale:3,quantity_scale:6,money_increment:1,price_increment:1,quantity_increment:1};
        let observations=vec![("2024-01-02".into(),"2024-01-02".into(),1),("2024-01-03".into(),"2024-01-03".into(),2)];
        let bars=restored_price_bars(&rows,&policy,&scales,&observations,"2024-01-02","2024-01-03").unwrap();
        // Before 2:1 split, future factors are 2 * 0.5 = 1. After it, tail factor is 0.5.
        assert_eq!([bars[0].open,bars[0].high,bars[0].low,bars[0].close],[10.0,14.0,8.0,12.0]);
        assert_eq!([bars[1].open,bars[1].high,bars[1].low,bars[1].close],[10.0,13.0,9.0,12.0]);
        assert_eq!(rows["2024-01-03"].quote_high,26.0); // evidence unchanged
        let hash="a".repeat(64);let bundle=format!("mdbv3-sha256-{hash}");
        cash_price_source_binding(&bundle,&hash,&hash,&policy,&policy).unwrap();
        assert!(cash_price_source_binding(&bundle,&hash,&"b".repeat(64),&policy,&policy).is_err());
        let mut wrong=policy.clone();wrong["execution_transform"]=json!("none");
        assert!(cash_price_source_binding(&bundle,&hash,&hash,&wrong,&policy).is_err());
    }
}

#[cfg(test)]
mod cash_price_cancellation_tests {
    use std::{cell::Cell, fs::File, sync::Arc};
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};

    #[test]
    fn cash_price_source_cancel_stops_after_first_batch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("batches.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1,2,3]))]).unwrap();
        let mut writer = ArrowWriter::try_new(File::create(&path).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap(); writer.close().unwrap();
        let reader = || ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap().with_batch_size(1).build().unwrap();
        let expected: Vec<i64> = reader().map(|batch| batch.unwrap().column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0)).collect();
        for _route in ["cash", "stock", "execution"] {
            let decoded = Cell::new(0);
            let canceled = Cell::new(false);
            let mut partial = Vec::new();
            let counted = reader().inspect(|_| decoded.set(decoded.get()+1));
            let result = crate::market_data_kernel::for_each_cancellable_batch(counted, &|| canceled.get(), |batch| {
                partial.push(batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0));
                canceled.set(true); Ok(())
            });
            assert_eq!(result.unwrap_err(), "canceled");
            assert_eq!(decoded.get(), 1);
            assert_eq!(partial, vec![1]);
            let mut complete = Vec::new();
            crate::market_data_kernel::for_each_cancellable_batch(reader(), &|| false, |batch| {
                complete.push(batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0)); Ok(())
            }).unwrap();
            assert_eq!(complete, expected);
        }
        dir.close().unwrap();
    }
}
