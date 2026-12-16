//! Wave 1 research goldens. Use the embedded exchange calendars and real ZSTD
//! files throughout. Fixtures never depend on a live provider.
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringArray, TimestampNanosecondArray,
};
use chrono::{DateTime, NaiveDate, Utc};
use lo2cin4bt_core::pit_pipeline::*;
use lo2cin4bt_core::static_exchange_calendars::{
    static_sessions_in_range, StaticCalendarId, StaticSessionWindow,
};
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    path::Path,
    sync::Arc,
};

const DAY: i64 = 86_400_000_000_000;
const WORKSPACE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../workspace");

struct Track {
    calendar: StaticCalendarId,
    symbols: &'static [&'static str],
    features: [&'static str; 2],
}
const TRACKS: [Track; 2] = [
    Track {
        calendar: StaticCalendarId::Crypto247,
        symbols: &["BTC"],
        features: ["on-chain", "net-liquidity"],
    },
    Track {
        calendar: StaticCalendarId::Xnys,
        symbols: &["QQQ", "SPY", "TLT", "GLD"],
        features: ["macro", "vol-term-structure"],
    },
];

fn sessions(track: &Track) -> Vec<StaticSessionWindow> {
    static_sessions_in_range(track.calendar, date("2023-01-03"), date("2024-04-30")).unwrap()
}

fn date(s: &str) -> NaiveDate {
    s.parse().unwrap()
}
fn ns(dt: DateTime<Utc>) -> i64 {
    dt.timestamp_nanos_opt().unwrap()
}

fn row(day: NaiveDate, time: i64, value: f64) -> PitRow {
    PitRow {
        obs_date: day,
        released_at: Some(time - 2),
        first_seen_at: Some(time - 1),
        available_at: Some(time),
        visible_ts: None,
        is_final: true,
        revision_seq: 1,
        value: Some(value),
    }
}

fn write_fixture(path: &Path, rows: &[PitRow], entities: Option<&[&str]>, codec: Compression) {
    let clock = |f: fn(&PitRow) -> Option<i64>| -> ArrayRef {
        Arc::new(TimestampNanosecondArray::from_iter(rows.iter().map(f)).with_timezone("UTC"))
    };
    let mut columns: Vec<(&str, ArrayRef)> = vec![
        (
            "obs_date",
            Arc::new(Date32Array::from_iter_values(
                rows.iter()
                    .map(|r| (r.obs_date - date("1970-01-01")).num_days() as i32),
            )),
        ),
        ("released_at", clock(|r| r.released_at)),
        ("first_seen_at", clock(|r| r.first_seen_at)),
        ("available_at", clock(|r| r.available_at)),
        (
            "revision_seq",
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|r| r.revision_seq as i64),
            )),
        ),
        (
            "value",
            Arc::new(Float64Array::from_iter(rows.iter().map(|r| r.value))),
        ),
    ];
    if let Some(entities) = entities {
        columns.push((
            "entity_id",
            Arc::new(StringArray::from_iter_values(entities.iter().copied())),
        ));
        columns.push((
            "is_final",
            Arc::new(BooleanArray::from_iter(
                rows.iter().map(|r| Some(r.is_final)),
            )),
        ));
    } else {
        columns.push((
            "is_final",
            Arc::new(Int32Array::from_iter_values(
                rows.iter().map(|r| i32::from(r.is_final)),
            )),
        ));
    }
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let props = WriterProperties::builder().set_compression(codec).build();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn policy(limit: u32) -> SeriesPolicy {
    SeriesPolicy {
        ffill_limit: limit,
        lag_days: None,
        allow_zero_streak: false,
        breakpoints: Vec::new(),
    }
}

fn snapshot(
    track: &Track,
    grid: &[StaticSessionWindow],
    t: usize,
    changed: bool,
) -> (PitDataset, PitManifest) {
    let dir = tempfile::tempdir_in(WORKSPACE).unwrap();
    let clock = |i: usize| ns(grid[i].close_utc);
    let zstd = Compression::ZSTD(Default::default());
    let mut series = std::collections::BTreeMap::new();
    for (index, feature) in track.features.iter().enumerate() {
        let mut rows = Vec::new();
        let mut entities = Vec::new();
        // A common series and a panel with genuinely separate histories.
        let symbols = if index == 0 {
            &track.symbols[..1]
        } else {
            track.symbols
        };
        for (asset, &symbol) in symbols.iter().enumerate() {
            let offset = (asset * 10 + index * 100) as f64;
            let mut history: Vec<_> = grid
                .iter()
                .enumerate()
                .take(t)
                .filter(|(i, _)| i % 13 != 0 || *i == t - 1)
                .map(|(i, session)| row(session.date, clock(i), offset + 1.0 + (i % 29) as f64))
                .collect();
            let last = *history.last().unwrap();
            // Announced before t in the baseline, but first received one ns
            // after t. In the alternate snapshot, publication itself is later.
            history.push(PitRow {
                released_at: Some(if changed { clock(t + 2) } else { clock(t) - 1 }),
                first_seen_at: Some(clock(t) + 1),
                available_at: Some(clock(t)),
                revision_seq: 2,
                value: Some(offset + if changed { 800.0 } else { 400.0 }),
                ..last
            });
            history.push(PitRow {
                is_final: false,
                revision_seq: 99,
                value: Some(-999.0),
                ..last
            });
            history.push(row(
                grid[t + 3].date,
                clock(t + 3),
                if changed { 1e8 } else { 1.0 },
            ));
            history.reverse();
            entities.extend(std::iter::repeat_n(symbol, history.len()));
            rows.extend(history);
        }
        if index == 1 {
            rows.push(PitRow {
                is_final: false,
                ..rows[0]
            });
            entities.push("tentative-only");
        }
        let path = dir.path().join(format!("{feature}.parquet"));
        write_fixture(&path, &rows, (index == 1).then_some(&entities), zstd);
        let bytes = fs::read(&path).unwrap();
        let single = read_pit_parquet(&path).unwrap();
        assert_eq!(
            single.source_sha256(),
            format!("{:x}", Sha256::digest(&bytes))
        );
        assert_eq!(fs::read(&path).unwrap(), bytes);
        series.insert(feature.to_string(), policy(7));
    }
    let data = read_pit_parquet(dir.path()).unwrap();
    assert_eq!(data.series().len(), 1 + track.symbols.len());
    assert_eq!(
        data.source_sha256(),
        read_pit_parquet(dir.path()).unwrap().source_sha256()
    );
    let manifest = PitManifest {
        schema_version: PitVersion::V1,
        source_sha256: data.source_sha256().to_owned(),
        series,
    };
    (data, manifest)
}

fn transforms(ts: &[i64], v: &[Option<f64>]) -> Vec<Vec<Option<u64>>> {
    [
        v.to_vec(),
        period_return(v, 3).unwrap(),
        period_diff(v, 5).unwrap(),
        yoy(ts, v).unwrap(),
        rolling_zscore(v, 7).unwrap(),
        rolling_percentile_rank(v, 9).unwrap(),
        fracdiff_ffd(v, 0.45, 0.003).unwrap(),
    ]
    .into_iter()
    .map(|series| series.into_iter().map(|x| x.map(f64::to_bits)).collect())
    .collect()
}

fn compare_features(ts: &[i64], t: usize, before: &[Option<f64>], after: &[Option<f64>]) {
    let actual = transforms(ts, before);
    let altered = transforms(ts, after);
    let prefix = transforms(&ts[..=t], &before[..=t]);
    for (i, values) in actual.iter().enumerate() {
        assert!(
            values[..=t].iter().any(Option::is_some),
            "empty transform {i}"
        );
        assert_eq!(values[..=t], altered[i][..=t], "mutated transform {i}");
        assert_eq!(values[..=t], prefix[i], "truncated transform {i}");
    }
}

fn bar_bits(b: &FlowBar) -> (i64, i64, [u64; 6]) {
    (
        b.bar_open_ts,
        b.bar_close_ts,
        [b.open, b.high, b.low, b.close, b.volume, b.dollar_volume].map(f64::to_bits),
    )
}

#[test]
fn g29_pit_future_perturbation_zero_leakage() {
    for track in TRACKS {
        let grid = sessions(&track);
        let ts: Vec<_> = grid.iter().map(|s| ns(s.close_utc)).collect();
        let t = grid.len() - 6;
        let (base, manifest) = snapshot(&track, &grid, t, false);
        let (altered, new_manifest) = snapshot(&track, &grid, t, true);
        assert_ne!(base.source_sha256(), altered.source_sha256());
        assert!(altered.align(&manifest, &ts).is_err());
        let before = base.align(&manifest, &ts).unwrap();
        let after = altered.align(&new_manifest, &ts).unwrap();
        let prefix = base.align(&manifest, &ts[..=t]).unwrap();
        for (key, a) in &before {
            let b = &after[key];
            assert_eq!(&a[..=t], &b[..=t]);
            assert_eq!(&a[..=t], &prefix[key]);
            assert_eq!(a[t].revision_seq, Some(1));
            assert_eq!(a[t].visible_ts, Some(ts[t - 1]));
            assert_eq!(
                a[t].days_since_last_update,
                Some(((ts[t].div_euclid(DAY)) - ts[t - 1].div_euclid(DAY)) as u32)
            );
            assert_eq!(a[t + 1].revision_seq, Some(2));
            assert_eq!(b[t + 1].revision_seq, Some(1));
            assert_eq!(b[t + 2].revision_seq, Some(2));
            assert_ne!(a[t + 2].value, b[t + 2].value);
            assert!(a.iter().chain(b).all(|p| p.revision_seq != Some(99)));
            let values =
                |points: &[AlignedPoint]| points.iter().map(|x| x.value).collect::<Vec<_>>();
            compare_features(&ts, t, &values(a), &values(b));
        }
        for (asset, symbol) in track.symbols.iter().enumerate() {
            let bars = |changed: bool| {
                grid.iter()
                    .enumerate()
                    .map(|(i, s)| {
                        let scale = if changed && i > t { 1000.0 } else { 1.0 };
                        let p = (100.0 + (asset * 10 + i % 17) as f64) * scale;
                        FlowBar::from_ohlcv(
                            ns(s.open_utc),
                            ts[i],
                            p,
                            p + 3.,
                            p - 1.,
                            p + 1.,
                            (i % 7 + 1) as f64 * scale,
                        )
                    })
                    .collect::<Vec<_>>()
            };
            let (a, b) = (bars(false), bars(true));
            assert_ne!(a[t + 1].volume, b[t + 1].volume, "{symbol}");
            let closes = |bars: &[FlowBar]| bars.iter().map(|x| Some(x.close)).collect::<Vec<_>>();
            compare_features(&ts, t, &closes(&a), &closes(&b));
            for (builder, threshold) in [
                (
                    build_dollar_bars as fn(&[FlowBar], f64) -> Result<FlowBars, PitError>,
                    1500.,
                ),
                (build_volume_bars, 15.),
            ] {
                let closed = |input: &[FlowBar]| {
                    builder(input, threshold)
                        .unwrap()
                        .closed
                        .iter()
                        .filter(|x| x.bar_close_ts <= ts[t])
                        .map(bar_bits)
                        .collect::<Vec<_>>()
                };
                let expected = closed(&a[..=t]);
                assert!(!expected.is_empty());
                assert_eq!(expected, closed(&a), "{symbol}");
                assert_eq!(expected, closed(&b), "{symbol}");
            }
        }
    }
}

#[test]
fn g30_dollar_volume_bars_and_cusum_exact_rollover() {
    const MINUTE: i64 = 60_000_000_000;
    for track in TRACKS {
        let grid = sessions(&track);
        for (index, &symbol) in track.symbols.iter().enumerate() {
            for width in [Some(MINUTE), Some(5 * MINUTE), None] {
                let prices = [10., 11., 17., 15., 9.];
                let volume = [6., 5., 5., 1., 1.];
                let bars: Vec<_> = prices
                    .iter()
                    .enumerate()
                    .map(|(i, &close)| {
                        let (start, end) = match width {
                            Some(w) => {
                                let start = ns(grid[index].open_utc) + i as i64 * w;
                                (start, start + w)
                            }
                            None => (ns(grid[i + index].open_utc), ns(grid[i + index].close_utc)),
                        };
                        FlowBar::from_ohlcv(
                            start,
                            end,
                            close - 0.5,
                            close + 1.,
                            close - 1.,
                            close,
                            volume[i],
                        )
                    })
                    .collect();
                assert_eq!(
                    bars.iter().map(|b| b.dollar_volume).collect::<Vec<_>>(),
                    [60., 55., 85., 15., 9.]
                );
                let dollars = build_dollar_bars(&bars, 100.).unwrap();
                assert_eq!(
                    dollars.closed,
                    [
                        FlowBar {
                            bar_open_ts: bars[0].bar_open_ts,
                            bar_close_ts: bars[1].bar_close_ts,
                            open: 9.5,
                            high: 12.,
                            low: 9.,
                            close: 11.,
                            volume: 11.,
                            dollar_volume: 115.
                        },
                        FlowBar {
                            bar_open_ts: bars[2].bar_open_ts,
                            bar_close_ts: bars[3].bar_close_ts,
                            open: 16.5,
                            high: 18.,
                            low: 14.,
                            close: 15.,
                            volume: 6.,
                            dollar_volume: 100.
                        },
                    ],
                    "{symbol}"
                );
                assert_eq!(dollars.residual, Some(bars[4]));
                let volumes = build_volume_bars(&bars, 6.).unwrap();
                assert_eq!(
                    volumes.closed,
                    [
                        bars[0],
                        FlowBar {
                            bar_open_ts: bars[1].bar_open_ts,
                            bar_close_ts: bars[2].bar_close_ts,
                            open: 10.5,
                            high: 18.,
                            low: 10.,
                            close: 17.,
                            volume: 10.,
                            dollar_volume: 140.,
                        }
                    ]
                );
                assert_eq!(
                    volumes.residual,
                    Some(FlowBar {
                        bar_open_ts: bars[3].bar_open_ts,
                        bar_close_ts: bars[4].bar_close_ts,
                        open: 14.5,
                        high: 16.,
                        low: 8.,
                        close: 9.,
                        volume: 2.,
                        dollar_volume: 24.,
                    })
                );
                for (flow, threshold, expected) in
                    [(Flow::Dollars, 100., dollars), (Flow::Volume, 6., volumes)]
                {
                    for split in 1..bars.len() {
                        let mut builder = BarBuilder::new(flow, threshold).unwrap();
                        let mut closed = vec![];
                        for chunk in [&bars[..split], &bars[split..]] {
                            for &bar in chunk {
                                if let Some(complete) = builder.push(bar).unwrap() {
                                    closed.push(complete);
                                }
                            }
                        }
                        assert_eq!(closed, expected.closed);
                        assert_eq!(builder.residual(), expected.residual);
                    }
                }
                let levels: Vec<_> = bars.iter().map(|b| (b.bar_close_ts, b.close)).collect();
                assert_eq!(
                    cusum_filter(&levels, 2.).unwrap(),
                    [levels[2].0, levels[4].0]
                );
            }
        }
    }
    // No event on equality. The +2, -1, +2 sequence first crosses at t=3.
    assert_eq!(
        cusum_filter(
            &[
                (0, 0.),
                (1, 2.),
                (2, 1.),
                (3, 3.),
                (4, 4.),
                (5, 2.),
                (6, 1.)
            ],
            2.
        )
        .unwrap(),
        [3, 6]
    );
}

#[test]
fn g31_ffd_stationarity_and_bounded_ffill_guardrails() {
    assert_eq!(
        ffd_weights(0.5, 0.0390625).unwrap(),
        [1., -0.5, -0.125, -0.0625, -0.0390625]
    );
    let mut state = 0x13579bdu32;
    let noise: Vec<_> = (0..1024)
        .map(|_| {
            state = state.wrapping_mul(1664525).wrapping_add(1013904223);
            f64::from(state) / 2147483648.0 - 1.
        })
        .collect();
    let walk: Vec<_> = noise
        .iter()
        .scan(100., |sum, x| {
            *sum += x;
            Some(*sum)
        })
        .collect();
    let cutoff = -2.9;
    assert!(adf_t_statistic(&walk, 1).unwrap() > cutoff);
    assert_eq!(
        min_stationary_d(&noise, 20, 0.001, 1, cutoff).unwrap(),
        Some(0.0)
    );
    let d = min_stationary_d(&walk, 20, 0.001, 1, cutoff)
        .unwrap()
        .unwrap();
    assert!(d > 0. && d < 1.);
    let train: Vec<_> = walk.iter().copied().map(Some).collect();
    for i in 0..=(d * 20.).round() as usize {
        let order = i as f64 / 20.;
        let transformed: Vec<_> = fracdiff_ffd(&train, order, 0.001)
            .unwrap()
            .into_iter()
            .flatten()
            .collect();
        assert_eq!(
            adf_t_statistic(&transformed, 1).unwrap() < cutoff,
            order == d
        );
    }

    let base = date("2024-04-16");
    let midnight = ns(base.and_hms_opt(0, 0, 0).unwrap().and_utc());
    let ts: Vec<_> = (0..10).map(|i| midnight + i * DAY).collect();
    let datum = |i: usize, x: f64| row(base + chrono::Duration::days(i as i64), ts[i], x);
    let mut clean = policy(2);
    let rows = [datum(1, 0.), datum(2, 0.), datum(6, 0.), datum(7, 0.)];
    let points = align_pit(&rows, &ts, &clean).unwrap();
    assert!(points[0].is_missing && !points[0].is_stale);
    assert_eq!(points[0].days_since_last_update, None);
    assert!(!points[1].is_zero_anomaly && points[2].is_zero_anomaly);
    assert_eq!(points[4].value, Some(0.));
    assert!(points[4].is_filled && !points[4].is_stale);
    assert_eq!(points[4].days_since_last_update, Some(2));
    assert!(points[5].is_stale && points[5].is_missing);
    assert_eq!(points[5].value, None);
    assert_eq!(points[5].days_since_last_update, Some(3));
    clean.allow_zero_streak = true;
    assert!(align_pit(&rows, &ts, &clean)
        .unwrap()
        .iter()
        .all(|p| !p.is_zero_anomaly));
    clean.allow_zero_streak = false;
    clean.ffill_limit = 9;
    clean.breakpoints.push(Breakpoint {
        start: date("2024-04-18"),
        end: date("2024-04-21"),
        action: BreakAction::Flag,
    });
    let flagged = align_pit(&rows, &ts, &clean).unwrap();
    assert!(flagged[2..6]
        .iter()
        .all(|p| p.is_breakpoint && p.value == Some(0.)));
    assert!(!flagged[1].is_breakpoint && !flagged[6].is_breakpoint);
    clean.breakpoints[0].action = BreakAction::Cut;
    let cut = align_pit(&rows, &ts, &clean).unwrap();
    assert!(cut[2..6]
        .iter()
        .all(|p| p.is_breakpoint && p.value.is_none()));
    assert_eq!(cut[6].value, Some(0.));
    assert!(!cut[6].is_zero_anomaly && cut[7].is_zero_anomaly);
    let sparse = align_pit(&rows[..1], &[ts[1], ts[6]], &clean).unwrap();
    assert!(sparse[1].is_missing && sparse[1].is_breakpoint);
}

#[test]
fn release_bounds_revisions_and_nulls_are_causal() {
    let day = date("2025-03-31");
    let start = ns(day.and_hms_opt(0, 0, 0).unwrap().and_utc());
    let release = start + 42 * DAY;
    let mut initial = row(day, release, 10.);
    initial.released_at = None;
    initial.first_seen_at = None;
    initial.available_at = None;
    assert!(initial.visibility(None).is_err());
    assert!(initial.visibility(Some(0)).is_err());
    assert_eq!(initial.visibility(Some(42)).unwrap(), release);
    initial.first_seen_at = Some(release + 1);
    assert_eq!(initial.visibility(Some(42)).unwrap(), release + 1);
    assert_eq!(initial.visibility(None).unwrap(), release + 1);
    initial.available_at = Some(release + 2);
    let mut amended = PitRow {
        revision_seq: 3,
        released_at: Some(release + 3),
        value: Some(11.),
        ..initial
    };
    amended.visible_ts = Some(release);
    assert!(amended.visibility(None).is_err());
    amended.visible_ts = Some(release + 3);
    let lower = PitRow {
        revision_seq: 2,
        released_at: Some(release + 4),
        value: Some(-1.),
        ..initial
    };
    let recent = row(date("2025-04-30"), release + 5, 12.);
    let late = PitRow {
        revision_seq: 4,
        released_at: Some(release + 6),
        value: Some(13.),
        ..initial
    };
    let withdrawn = PitRow {
        revision_seq: 2,
        released_at: Some(release + 7),
        value: None,
        ..recent
    };
    let tentative = PitRow {
        is_final: false,
        first_seen_at: None,
        available_at: None,
        ..initial
    };
    let rows = [withdrawn, tentative, recent, amended, lower, late, initial];
    let decisions: Vec<_> = (1..=7).map(|i| release + i).collect();
    let points = align_pit(&rows, &decisions, &policy(1)).unwrap();
    assert_eq!(
        points.iter().map(|p| p.value).collect::<Vec<_>>(),
        [
            None,
            Some(10.),
            Some(11.),
            Some(11.),
            Some(12.),
            Some(12.),
            Some(13.)
        ]
    );
    assert!(points[6].is_filled);
    let removed = align_pit(&[recent, withdrawn], &decisions, &policy(1)).unwrap();
    assert!(removed.last().unwrap().is_missing);
    assert!(align_pit(&[recent, recent], &decisions, &policy(1)).is_err());
    assert!(align_pit(&rows, &[release, release], &policy(1)).is_err());
}

#[test]
fn manifest_controls_lag_and_rejects_unverified_files() {
    let schema: serde_json::Value = serde_json::from_str(include_str!(
        "../../../backtester/contracts/runtime/pit-data-v1.schema.json"
    ))
    .unwrap();
    let dir = tempfile::tempdir_in(WORKSPACE).unwrap();
    let path = dir.path().join("lagged.parquet");
    let day = date("2024-06-01");
    let mut record = row(day, 0, 3.);
    record.released_at = None;
    record.first_seen_at = None;
    record.available_at = None;
    write_fixture(&path, &[record], None, Compression::UNCOMPRESSED);
    assert!(read_pit_parquet(&path).is_err());
    write_fixture(
        &path,
        &[record],
        None,
        Compression::ZSTD(Default::default()),
    );
    let data = read_pit_parquet(&path).unwrap();
    let mut spec = serde_json::json!({
        "schema_version": schema["properties"]["schema_version"]["const"],
        "source_sha256": data.source_sha256(),
        "series": {"lagged": {"ffill_limit": 1, "allow_zero_streak": true,
            "breakpoints": [{"start":"2024-06-04", "end":"2024-06-04", "action":"flag"}]}}
    });
    let ts = ns(day.and_hms_opt(0, 0, 0).unwrap().and_utc()) + 2 * DAY;
    let decisions = [ts - 1, ts, ts + DAY];
    let bad: PitManifest = serde_json::from_value(spec.clone()).unwrap();
    assert!(data.align(&bad, &decisions).is_err());
    spec["series"]["lagged"]["lag_days"] = 2.into();
    let manifest: PitManifest = serde_json::from_value(spec).unwrap();
    let aligned = data.align(&manifest, &decisions).unwrap();
    let values = aligned.values().next().unwrap();
    assert!(values[0].is_missing);
    assert_eq!(values[1].value, Some(3.));
    assert!(values[2].is_breakpoint && values[2].is_filled);
}

#[test]
fn text_clocks_use_offsets_and_check_supplied_visibility() {
    let dir = tempfile::tempdir_in(WORKSPACE).unwrap();
    let path = dir.path().join("part.parquet");
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "series_id",
            Arc::new(StringArray::from(vec!["cpi", "rates"])),
        ),
        (
            "obs_date",
            Arc::new(StringArray::from(vec!["2025-03-01"; 2])),
        ),
        (
            "released_at",
            Arc::new(StringArray::from(vec![None, Some("2025-04-10T12:00:00Z")])),
        ),
        (
            "first_seen_at",
            Arc::new(StringArray::from(vec!["2025-04-10T20:30:00+08:00"; 2])),
        ),
        (
            "available_at",
            Arc::new(StringArray::from(vec!["2025-04-10T12:30:00.000000001Z"; 2])),
        ),
        (
            "visible_ts",
            Arc::new(StringArray::from(vec!["2025-04-10T12:30:00.000000001Z"; 2])),
        ),
        ("revision_seq", Arc::new(Int32Array::from(vec![0; 2]))),
        ("value", Arc::new(Int64Array::from(vec![100, 0]))),
        ("is_final", Arc::new(BooleanArray::from(vec![true; 2]))),
    ];
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let data = read_pit_parquet(&path).unwrap();
    let receipt = ns(date("2025-04-10").and_hms_opt(12, 30, 0).unwrap().and_utc());
    assert_eq!(data.series().len(), 2);
    for (key, rows) in data.series() {
        assert_eq!(rows[0].first_seen_at, Some(receipt));
        assert_eq!(rows[0].visible_ts, Some(receipt + 1));
        let out = align_pit(rows, &[receipt, receipt + 1], &policy(0)).unwrap();
        assert!(out[0].is_missing);
        assert_eq!(
            out[1].value,
            Some(if key.series_id == "cpi" { 100. } else { 0. })
        );
    }
}

#[test]
fn transforms_do_not_substitute_for_undefined_windows() {
    let v = [None, Some(0.), Some(2.), Some(4.), Some(4.)];
    assert_eq!(
        period_return(&v, 1).unwrap(),
        [None, None, None, Some(1.), Some(0.)]
    );
    assert_eq!(
        period_diff(&v, 2).unwrap(),
        [None, None, None, Some(4.), Some(2.)]
    );
    assert_eq!(
        rolling_zscore(&v, 3).unwrap()[..4],
        [None, None, None, Some(1.)]
    );
    assert_eq!(rolling_zscore(&v, 2).unwrap()[4], None);
    assert_eq!(
        rolling_percentile_rank(&v, 3).unwrap(),
        [None, None, None, Some(1.), Some(1.)]
    );
    assert_eq!(
        rolling_percentile_rank(&[Some(3.), Some(1.), Some(2.)], 3).unwrap()[2],
        Some(2. / 3.)
    );
    let ts = ["2023-02-28", "2024-02-29", "2024-03-01"]
        .map(|d| ns(date(d).and_hms_opt(0, 0, 0).unwrap().and_utc()));
    assert_eq!(
        yoy(&ts, &[Some(2.), Some(5.), Some(9.)]).unwrap(),
        [None, Some(1.5), None]
    );
    assert!(rolling_zscore(&v, 0).is_err());
    assert!(period_diff(&v, 0).is_err());
}

#[test]
fn invalid_flows_do_not_corrupt_an_open_bar() {
    let bar = FlowBar::from_ohlcv(10, 20, 2., 3., 1., 2., 10.);
    let mut builder = BarBuilder::new(Flow::Dollars, 40.).unwrap();
    assert_eq!(builder.push(bar).unwrap(), None);
    assert!(builder.push(bar).is_err());
    let next = FlowBar {
        bar_open_ts: 20,
        bar_close_ts: 30,
        ..bar
    };
    assert!(builder.push(FlowBar { high: 1., ..next }).is_err());
    assert!(builder
        .push(FlowBar {
            volume: -1.,
            ..next
        })
        .is_err());
    assert!(builder
        .push(FlowBar {
            dollar_volume: f64::NAN,
            ..next
        })
        .is_err());
    assert_eq!(builder.residual(), Some(bar));
    assert_eq!(builder.push(next).unwrap().unwrap().dollar_volume, 40.);
    assert!(builder.residual().is_none());
    assert!(build_volume_bars(&[bar], 0.).is_err());
    assert!(cusum_filter(&[(1, 0.), (1, 1.)], 1.).is_err());
    assert!(cusum_filter(&[], f64::NAN).is_err());
}
