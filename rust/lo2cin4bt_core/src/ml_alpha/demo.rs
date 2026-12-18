//! Synthetic PIT inputs on the same session clocks as custom studies.
use super::*;
use crate::{
    factor_store::{seal_factor, FactorSpec, FactorTemplate},
    pit_pipeline::{read_pit_parquet, PitManifest, PitVersion, SeriesKey, SeriesPolicy},
    static_exchange_calendars::{static_sessions_in_range, StaticCalendarId, StaticSessionWindow},
};
use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray,
};
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::Path,
    sync::Arc,
};
fn tree(objective: Objective) -> ModelSpec {
    ModelSpec::Gbdt(GbdtConfig {
        objective,
        n_estimators: 32,
        max_depth: 2,
        learning_rate: 0.2,
        seed: 7,
        ..Default::default()
    })
}

fn features(symbol: &str, t: usize, offset: usize) -> [(&'static str, f64); 4] {
    let level = ((t + offset) % 4) as f64;
    let noise = ((t * 7 + offset) % 11) as f64;
    if symbol == "BTC" {
        [
            ("protocol_revenue", level + 1.),
            ("protocol_fees", 10.),
            ("liquidity", noise + 10.),
            ("reserves", 8.),
        ]
    } else {
        [
            ("vix3m", 18. + level),
            ("vix", 19.),
            ("hy_oas", noise + 2.),
            ("ig_oas", 1.),
        ]
    }
}

pub fn demo_request(root: &Path, preset: &str) -> AlphaResult<ResearchRequest> {
    let (calendar, symbols): (StaticCalendarId, &[&str]) = match preset {
        "btc" => (StaticCalendarId::Crypto247, &["BTC"]),
        "etfs" => (StaticCalendarId::Xnys, &["QQQ", "SPY", "TLT", "GLD"]),
        _ => return Err("unknown synthetic preset".into()),
    };
    let grid = static_sessions_in_range(calendar, "2024-02-01".parse()?, "2024-07-15".parse()?)?;
    let grid = grid.get(..96).ok_or("incomplete demo calendar")?;
    synthetic_request(root, preset, calendar, symbols, grid, 80)
}

pub(crate) fn synthetic_request(
    root: &Path,
    preset: &str,
    calendar: StaticCalendarId,
    symbols: &[&str],
    grid: &[StaticSessionWindow],
    holdout: usize,
) -> AlphaResult<ResearchRequest> {
    let times = grid
        .iter()
        .map(|s| {
            s.close_utc
                .timestamp_nanos_opt()
                .ok_or("invalid demo close")
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut panel = Vec::new();
    let mut bars = BTreeMap::new();
    for (offset, &symbol) in symbols.iter().enumerate() {
        let mut prices = Vec::new();
        for (i, s) in grid.iter().enumerate() {
            for (name, value) in features(symbol, i, offset) {
                panel.push((name, symbol, s.session_label.as_str(), times[i], value));
            }
            let open = 100. + ((i + offset) % 3) as f64;
            let expected_up = matches!((i + offset) % 4, 0 | 3);
            let up = expected_up != (i % 13 == 1);
            prices.push(DailyBar {
                session: s.session_label.clone(),
                open,
                close: open * if up { 1.02 } else { 0.98 },
            });
        }
        bars.insert(symbol.to_owned(), prices);
    }
    let ts = |lag: i64| -> ArrayRef {
        Arc::new(
            TimestampNanosecondArray::from_iter_values(panel.iter().map(|e| e.3 - lag))
                .with_timezone("UTC"),
        )
    };
    let n = panel.len();
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "series_id",
            Arc::new(StringArray::from_iter_values(panel.iter().map(|e| e.0))),
        ),
        (
            "entity_id",
            Arc::new(StringArray::from_iter_values(panel.iter().map(|e| e.1))),
        ),
        (
            "obs_date",
            Arc::new(StringArray::from_iter_values(panel.iter().map(|e| e.2))),
        ),
        ("released_at", ts(2)),
        ("first_seen_at", ts(1)),
        ("available_at", ts(0)),
        ("revision_seq", Arc::new(Int64Array::from(vec![1i64; n]))),
        ("is_final", Arc::new(BooleanArray::from(vec![true; n]))),
        (
            "value",
            Arc::new(Float64Array::from_iter_values(panel.iter().map(|e| e.4))),
        ),
    ];
    let batch = RecordBatch::try_from_iter(columns)?;
    let path = root.join("pit.parquet");
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let mut writer = ArrowWriter::try_new(File::create_new(&path)?, batch.schema(), Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    let data = read_pit_parquet(&path)?;
    let policy = SeriesPolicy {
        ffill_limit: 1,
        lag_days: None,
        allow_zero_streak: true,
        breakpoints: vec![],
    };
    let manifest = PitManifest {
        schema_version: PitVersion::V1,
        source_sha256: data.source_sha256().to_owned(),
        series: data
            .series()
            .keys()
            .map(|k| (k.series_id.clone(), policy.clone()))
            .collect(),
    };
    let mut factors = BTreeMap::new();
    for &symbol in symbols {
        let mut dirs = Vec::new();
        for pair in features(symbol, 0, 0).chunks_exact(2) {
            let left = pair[0].0.to_owned();
            let right = pair[1].0.to_owned();
            let dir = root.join(format!("{symbol}-{left}"));
            let spec = FactorSpec {
                factor_id: left.clone(),
                version: "1".into(),
                clock: calendar.as_str().into(),
                unit: "points".into(),
                inputs: pair
                    .iter()
                    .map(|(id, _)| {
                        (
                            id.to_string(),
                            SeriesKey {
                                series_id: id.to_string(),
                                entity_id: Some(symbol.into()),
                            },
                        )
                    })
                    .collect(),
                expression_or_template: if left == "protocol_revenue" {
                    FactorTemplate::Ratio {
                        numerator: left,
                        denominator: right,
                    }
                } else {
                    FactorTemplate::Spread { left, right }
                },
                stationarity_params: BTreeMap::new(),
            };
            seal_factor(&dir, &spec, &data, &manifest, &times)?;
            dirs.push(dir);
        }
        factors.insert(symbol.to_owned(), dirs);
    }
    Ok(ResearchRequest {
        signal_id: format!("synthetic-{preset}"),
        market: Market { calendar, bars },
        factors,
        model: tree(Objective::Regression),
        meta: Some(tree(Objective::Binary)),
        bet_steps: Some(20),
        fold_policy: FoldPolicy {
            warmup_bars: 32,
            fold_bars: 12,
            horizon_bars: 1,
            embargo_bars: 2,
            holdout_start_ts: times[holdout],
        },
        trial_count: 3,
        vault_dir: root.join("vault"),
        execution: Execution {
            starting_equity: 10000.,
            transaction_cost: 0.001,
            slippage: 0.0005,
            allocation: Allocation::LongBets,
        },
    })
}
pub fn run_demo(preset: &str, root: &Path) -> AlphaResult<Study> {
    let req = demo_request(root, preset)?;
    serde_json::to_writer_pretty(fs::File::create_new(root.join("research.json"))?, &req)?;
    discover_and_backtest(&req, &root.join("signal"))
}
