use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use thiserror::Error;

pub const PLOT_BUNDLE_SCHEMA_VERSION: &str = "plot_bundle.v1";
pub const MAX_PRICE_CHART_BARS: usize = 2_000;
pub const MAX_PRICE_CHART_MARKERS: usize = 6_000;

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
