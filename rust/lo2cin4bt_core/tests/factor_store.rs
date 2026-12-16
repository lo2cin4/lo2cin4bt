//! Wave 2 goldens. The same release schedule straddles a weekend and the
//! US daylight saving change on two different decision grids.
use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray,
};
use lo2cin4bt_core::{
    factor_store::*,
    pit_pipeline::{
        align_pit, period_diff, read_pit_parquet, PitDataset, PitManifest, PitRow, PitVersion,
        SeriesKey, SeriesPolicy,
    },
    static_exchange_calendars::{static_sessions_in_range, StaticCalendarId},
};
use parquet::{
    arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter},
    basic::Compression,
    file::properties::WriterProperties,
};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    sync::Arc,
};

const WORKSPACE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../workspace");
const TRACKS: [(StaticCalendarId, &[&str]); 2] = [
    (StaticCalendarId::Crypto247, &["BTC"]),
    (StaticCalendarId::Xnys, &["QQQ", "SPY", "TLT", "GLD"]),
];

fn closes(calendar: StaticCalendarId) -> Vec<i64> {
    static_sessions_in_range(
        calendar,
        "2024-03-08".parse().unwrap(),
        "2024-03-18".parse().unwrap(),
    )
    .unwrap()
    .iter()
    .take(6)
    .map(|s| s.close_utc.timestamp_nanos_opt().unwrap())
    .collect()
}

struct Event<'a> {
    symbol: &'a str,
    series: &'static str,
    date: &'static str,
    clocks: [i64; 3],
    revision: i64,
    value: f64,
}

// Materialize the vintage actually usable by the requested close.
// A new observation announced before decision 1 arrives one nanosecond late.
// Its revision is received at decision 3 but is usable only afterwards.
fn snapshot(symbols: &[&str], t: &[i64], through: i64) -> (PitDataset, PitManifest) {
    let mut events = Vec::new();
    let ready = |ts: i64| [ts - 2, ts - 1, ts];
    let delayed = [t[1] - 1, t[1] + 1, t[1]];
    let revised = [t[3] - 1, t[3], t[3] + 1];
    for (i, &symbol) in symbols.iter().enumerate() {
        let offset = i as f64;
        let mut add = |series, date, clocks: [i64; 3], revision, value| {
            if clocks.iter().all(|&ts| ts <= through) {
                events.push(Event {
                    symbol,
                    series,
                    date,
                    clocks,
                    revision,
                    value,
                });
            }
        };
        let series = if symbol == "BTC" {
            add("treasury_cash", "2024-03-07", ready(t[0] - 1), 1, 0.5);
            add("on_rrp", "2024-03-07", [t[0] - 2, t[0] + 1, t[0]], 1, 200.);
            add("protocol_fees", "2024-03-07", ready(t[0]), 1, 12.);
            add("protocol_fees", "2024-03-09", ready(t[3]), 1, 0.);
            add("protocol_fees", "2024-03-10", ready(t[5]), 1, 14.);
            [
                ("walcl", [8_000_000., 8_100_000., 7_900_000.]),
                ("protocol_revenue", [9., 15., 6.]),
            ]
        } else {
            add("vix", "2024-03-07", ready(t[0]), 1, 18.);
            add("ig_oas", "2024-03-07", ready(t[0]), 1, 1.);
            [("vix3m", [20., 24., 17.]), ("hy_oas", [4., 5., 3.])]
        };
        for (id, [base, late, correction]) in series {
            add(id, "2024-03-07", ready(t[0]), 1, base + offset);
            add(id, "2024-03-08", delayed, 1, late + offset);
            add(id, "2024-03-08", revised, 2, correction + offset);
        }
    }

    let clock = |i: usize| -> ArrayRef {
        Arc::new(
            TimestampNanosecondArray::from_iter_values(events.iter().map(|e| e.clocks[i]))
                .with_timezone("UTC"),
        )
    };
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "series_id",
            Arc::new(StringArray::from_iter_values(
                events.iter().map(|e| e.series),
            )),
        ),
        (
            "entity_id",
            Arc::new(StringArray::from_iter_values(
                events.iter().map(|e| e.symbol),
            )),
        ),
        (
            "obs_date",
            Arc::new(StringArray::from_iter_values(events.iter().map(|e| e.date))),
        ),
        ("released_at", clock(0)),
        ("first_seen_at", clock(1)),
        ("available_at", clock(2)),
        (
            "revision_seq",
            Arc::new(Int64Array::from_iter_values(
                events.iter().map(|e| e.revision),
            )),
        ),
        (
            "is_final",
            Arc::new(BooleanArray::from(vec![true; events.len()])),
        ),
        (
            "value",
            Arc::new(Float64Array::from_iter_values(
                events.iter().map(|e| e.value),
            )),
        ),
    ];
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let dir = tempfile::tempdir_in(WORKSPACE).unwrap();
    let path = dir.path().join("panel.parquet");
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let data = read_pit_parquet(&path).unwrap();
    let policy = SeriesPolicy {
        ffill_limit: 14,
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
    (data, manifest)
}

fn cases(
    calendar: StaticCalendarId,
    symbol: &str,
    offset: f64,
) -> [(FactorSpec, [Option<f64>; 6]); 2] {
    let spec = |id: &str, unit: &str, names: &[&str], expression_or_template| FactorSpec {
        factor_id: format!("{symbol}_{id}"),
        version: "1".into(),
        clock: calendar.as_str().into(),
        unit: unit.into(),
        inputs: names
            .iter()
            .map(|&name| {
                (
                    name.to_owned(),
                    SeriesKey {
                        series_id: name.into(),
                        entity_id: Some(symbol.into()),
                    },
                )
            })
            .collect(),
        expression_or_template,
        stationarity_params: BTreeMap::new(),
    };
    if symbol == "BTC" {
        [
            (
                spec(
                    "usd_net_liquidity",
                    "USD_billion",
                    &["walcl", "treasury_cash", "on_rrp"],
                    FactorTemplate::UsdNetLiquidity {
                        walcl_scale: 0.001,
                        treasury_cash_scale: 1000.,
                        on_rrp_scale: 1.,
                    },
                ),
                [
                    None,
                    Some(7300.),
                    Some(7400.),
                    Some(7400.),
                    Some(7200.),
                    Some(7200.),
                ],
            ),
            (
                spec(
                    "take_rate",
                    "ratio",
                    &["protocol_revenue", "protocol_fees"],
                    FactorTemplate::Ratio {
                        numerator: "protocol_revenue".into(),
                        denominator: "protocol_fees".into(),
                    },
                ),
                [
                    Some(0.75),
                    Some(0.75),
                    Some(1.25),
                    None,
                    None,
                    Some(6. / 14.),
                ],
            ),
        ]
    } else {
        [
            (
                spec(
                    "term",
                    "points",
                    &["vix3m", "vix"],
                    FactorTemplate::Spread {
                        left: "vix3m".into(),
                        right: "vix".into(),
                    },
                ),
                [2., 2., 6., 6., -1., -1.].map(|x| Some(x + offset)),
            ),
            (
                spec(
                    "credit_ema",
                    "points",
                    &["hy_oas", "ig_oas"],
                    FactorTemplate::Formula {
                        expression: "ema(hy_oas - ig_oas, 3)".into(),
                    },
                ),
                [None, None, Some(3.5), Some(3.75), Some(2.875), Some(2.4375)]
                    .map(|x| x.map(|v| v + offset)),
            ),
        ]
    }
}

fn bits(row: &FactorRow) -> (i64, Option<i64>, Option<u64>) {
    (row.decision_ts, row.visible_ts, row.value.map(f64::to_bits))
}

#[test]
fn manifest_is_required_and_binds_every_partition_and_policy() {
    let (calendar, symbols) = TRACKS[0];
    let t = closes(calendar);
    let (data, policy) = snapshot(symbols, &t, t[5]);
    let [(spec, _), _] = cases(calendar, "BTC", 0.);
    let dir = tempfile::tempdir_in(WORKSPACE).unwrap();
    let root = dir.path();
    let path = root.join("factor_manifest.json");
    seal_factor(root, &spec, &data, &policy, &t[..3]).unwrap();
    append_factor(root, &data, &policy, &t[3..]).unwrap();
    let original = fs::read(&path).unwrap();
    let alter = |edit: fn(&mut FactorManifest)| {
        let mut manifest = serde_json::from_slice(&original).unwrap();
        edit(&mut manifest);
        fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        read_factor(root).unwrap_err()
    };
    assert!(matches!(
        alter(|m| m.parquet_relative_path.insert_str(0, "../")),
        FactorError::InvalidPath
    ));
    assert!(matches!(
        alter(|m| m.tail_partitions[0].parquet_relative_path = r"C:\outside.parquet".into()),
        FactorError::InvalidPath
    ));
    assert!(matches!(
        alter(|m| m.row_count += 1),
        FactorError::RowCountMismatch
    ));
    assert!(matches!(
        alter(|m| m.content_hash = "0".repeat(64)),
        FactorError::ContentHashMismatch
    ));
    assert!(matches!(
        alter(|m| m.spec.unit.push('x')),
        FactorError::ContentHashMismatch
    ));
    assert!(matches!(
        alter(|m| m.future_perturbation_verified = false),
        FactorError::Invalid(_)
    ));
    let mut padded = original.clone();
    padded.push(b' ');
    fs::write(&path, padded).unwrap();
    assert!(matches!(
        read_factor(root),
        Err(FactorError::ContentHashMismatch)
    ));
    fs::remove_file(&path).unwrap();
    assert!(matches!(
        read_factor(root),
        Err(FactorError::MissingManifest)
    ));
}

#[test]
fn rejected_updates_preserve_the_sealed_factor() {
    let (calendar, symbols) = TRACKS[1];
    let t = closes(calendar);
    let (data, mut policy) = snapshot(symbols, &t, t[5]);
    let (past, past_policy) = snapshot(symbols, &t, t[1]);
    let [(spec, _), _] = cases(calendar, "QQQ", 0.);
    let dir = tempfile::tempdir_in(WORKSPACE).unwrap();
    let root = dir.path();
    seal_factor(root, &spec, &data, &policy, &t[..4]).unwrap();
    let path = root.join("factor_manifest.json");
    let original = fs::read(&path).unwrap();
    assert!(matches!(
        seal_factor(root, &spec, &data, &policy, &t),
        Err(FactorError::AlreadySealed)
    ));
    assert!(matches!(
        append_factor(root, &past, &past_policy, &t[4..]),
        Err(FactorError::HistoryMismatch)
    ));
    assert!(append_factor(root, &data, &policy, &t[3..]).is_err());
    policy.series.get_mut("vix").unwrap().ffill_limit += 1;
    assert!(matches!(
        append_factor(root, &data, &policy, &t[4..]),
        Err(FactorError::HistoryMismatch)
    ));
    assert_eq!(fs::read(&path).unwrap(), original);
    assert_eq!(read_factor(root).unwrap().rows.len(), 4);
}

#[test]
fn perturbation_rejects_vacuous_checks_cancellation_and_signed_zero_leaks() {
    let inputs = BTreeMap::from([
        ("x".into(), vec![None, Some(1.), Some(1.)]),
        ("y".into(), vec![None, Some(1.), Some(1.)]),
    ]);
    let check = |cutoff| {
        verify_future_perturbation_invariance(&[1, 2, 3], &inputs, cutoff, |x| {
            let future = x["x"][2].unwrap() - x["y"][2].unwrap();
            Ok(vec![Some(0.0_f64.copysign(future)), None, Some(1.)])
        })
    };
    assert!(matches!(
        check(2),
        Err(FactorError::LookAhead { decision_ts: 1, .. })
    ));
    assert!(check(0).is_err());
    assert!(check(3).is_err());
    assert!(verify_future_perturbation_invariance(&[1, 2, 3], &inputs, 2, |_| Ok(vec![])).is_err());
    let magnitude = BTreeMap::from([("x".into(), vec![None, Some(34.)])]);
    let leaky = verify_future_perturbation_invariance(&[1, 2], &magnitude, 1, |x| {
        Ok(vec![x["x"][1].map(f64::abs), None])
    });
    assert!(matches!(leaky, Err(FactorError::LookAhead { .. })));
}

#[test]
fn withdrawal_delays_selection_without_resetting_carry_age() {
    let day = 86_400_000_000_000;
    let event = |date: &str, ts, revision_seq, value| PitRow {
        obs_date: date.parse().unwrap(),
        released_at: Some(ts),
        first_seen_at: None,
        available_at: None,
        visible_ts: None,
        is_final: true,
        revision_seq,
        value,
    };
    let rows = [
        event("1970-01-01", 0, 1, Some(10.)),
        event("1970-01-02", day, 1, Some(20.)),
        event("1970-01-02", day + 1, 2, None),
    ];
    let policy = SeriesPolicy {
        ffill_limit: 1,
        lag_days: None,
        allow_zero_streak: true,
        breakpoints: vec![],
    };
    let points = align_pit(&rows, &[day, day + 1, 2 * day], &policy).unwrap();
    assert_eq!(points[0].value, Some(20.));
    assert_eq!(points[1].value, Some(10.));
    assert_eq!(points[1].visible_ts, Some(0));
    assert_eq!(points[1].selection_ts, Some(day + 1));
    assert!(points[2].is_stale);
}

#[test]
fn formula_preserves_distinct_case_sensitive_aliases() {
    let (calendar, symbols) = TRACKS[1];
    let t = closes(calendar);
    let (data, policy) = snapshot(symbols, &t, t[5]);
    let [(mut spec, expected), _] = cases(calendar, "QQQ", 0.);
    let long = spec.inputs.remove("vix3m").unwrap();
    spec.inputs.insert("VIX".into(), long);
    spec.expression_or_template = FactorTemplate::Formula {
        expression: "VIX - vix".into(),
    };
    let dir = tempfile::tempdir_in(WORKSPACE).unwrap();
    let table = seal_factor(dir.path(), &spec, &data, &policy, &t).unwrap();
    assert_eq!(
        table.rows.iter().map(|r| r.value).collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn formula_uses_frozen_ffd_and_disallows_future_windows() {
    let (calendar, symbols) = TRACKS[1];
    let t = closes(calendar);
    let (data, policy) = snapshot(symbols, &t, t[5]);
    let [(mut spec, _), _] = cases(calendar, "QQQ", 0.);
    let dir = tempfile::tempdir_in(WORKSPACE).unwrap();
    let root = dir.path();
    for expression in ["lag(vix3m, -1) - vix", "sma(vix, vix3m)", "lead(vix, 1)"] {
        spec.expression_or_template = FactorTemplate::Formula {
            expression: expression.into(),
        };
        assert!(seal_factor(root, &spec, &data, &policy, &t).is_err());
        assert!(!root.join("factor_manifest.json").exists());
    }
    spec.stationarity_params.insert(
        "vix3m".into(),
        FfdParams {
            d: 1.,
            threshold: 0.1,
        },
    );
    spec.expression_or_template = FactorTemplate::Formula {
        expression: "vix3m / vix".into(),
    };
    seal_factor(root, &spec, &data, &policy, &t[..2]).unwrap();
    let table = append_factor(root, &data, &policy, &t[2..]).unwrap();
    assert_eq!(table.rows[0].value, None);
    assert_eq!(table.rows[2].value, Some(4. / 18.));
    assert_eq!(
        replay_signal(root, &data, t[4]).unwrap().value,
        Some(-7. / 18.)
    );
}

#[test]
fn g32_factor_store_zstd_manifest_tamper_and_incremental_parity() {
    let schema: serde_json::Value = serde_json::from_str(include_str!(
        "../../../backtester/contracts/runtime/factor-table-v1.schema.json"
    ))
    .unwrap();
    for (calendar, symbols) in TRACKS {
        let t = closes(calendar);
        let [(first, p1), (second, p2), (last, p3)] =
            [t[1], t[3], t[5]].map(|through| snapshot(symbols, &t, through));
        assert_ne!(first.source_sha256(), second.source_sha256());
        assert_ne!(second.source_sha256(), last.source_sha256());
        for (i, symbol) in symbols.iter().enumerate() {
            for (spec, expected) in cases(calendar, symbol, i as f64) {
                let batch = tempfile::tempdir_in(WORKSPACE).unwrap();
                seal_factor(batch.path(), &spec, &last, &p3, &t).unwrap();
                let full = read_factor(batch.path()).unwrap();
                assert_eq!(full.manifest.row_count, 6);
                assert!(full.manifest.future_perturbation_verified);
                for (j, row) in full.rows.iter().enumerate() {
                    assert_eq!(row.decision_ts, t[j]);
                    assert_eq!(
                        row.value.map(f64::to_bits),
                        expected[j].map(f64::to_bits),
                        "{} row {j}",
                        spec.factor_id
                    );
                }
                if matches!(
                    spec.expression_or_template,
                    FactorTemplate::UsdNetLiquidity { .. }
                ) {
                    assert_eq!(full.rows[1].visible_ts, Some(t[0] + 1));
                    assert_eq!(full.rows[2].visible_ts, Some(t[1] + 1));
                    assert_eq!(full.rows[4].visible_ts, Some(t[3] + 1));
                }

                let incremental = tempfile::tempdir_in(WORKSPACE).unwrap();
                let root = incremental.path();
                let start = seal_factor(root, &spec, &first, &p1, &t[..2]).unwrap();
                let original = root.join(&start.manifest.parquet_relative_path);
                let bytes = fs::read(&original).unwrap();
                append_factor(root, &second, &p2, &t[2..4]).unwrap();
                append_factor(root, &last, &p3, &t[4..]).unwrap();
                assert_eq!(fs::read(original).unwrap(), bytes);

                let relocated = tempfile::tempdir_in(WORKSPACE).unwrap();
                let mut parts = Vec::new();
                for entry in fs::read_dir(root).unwrap() {
                    let entry = entry.unwrap();
                    let target = relocated.path().join(entry.file_name());
                    if target.extension().is_some_and(|ext| ext == "parquet") {
                        let reader = ParquetRecordBatchReaderBuilder::try_new(
                            File::open(entry.path()).unwrap(),
                        )
                        .unwrap();
                        assert_eq!(reader.metadata().file_metadata().num_rows(), 2);
                        for group in reader.metadata().row_groups() {
                            assert!(group
                                .columns()
                                .iter()
                                .all(|c| matches!(c.compression(), Compression::ZSTD(_))));
                        }
                        parts.push(target.clone());
                    } else if entry.file_name() != "factor_manifest.json" {
                        continue;
                    }
                    fs::copy(entry.path(), target).unwrap();
                }
                assert_eq!(parts.len(), 3);
                incremental.close().unwrap();
                let copy = read_factor(relocated.path()).unwrap();
                let manifest = serde_json::to_value(&copy.manifest).unwrap();
                assert_eq!(
                    manifest["schema_version"],
                    schema["properties"]["schema_version"]["const"]
                );
                for key in schema["required"].as_array().unwrap() {
                    assert!(
                        manifest.get(key.as_str().unwrap()).is_some(),
                        "missing {key}"
                    );
                }
                assert_eq!(
                    copy.manifest.input_fingerprints.pit_data_sha256,
                    last.source_sha256()
                );
                assert_eq!(
                    copy.manifest.input_fingerprints.aligned_sha256,
                    full.manifest.input_fingerprints.aligned_sha256
                );
                assert_eq!(
                    copy.rows.iter().map(bits).collect::<Vec<_>>(),
                    full.rows.iter().map(bits).collect::<Vec<_>>()
                );
                for path in parts {
                    let mut bytes = fs::read(&path).unwrap();
                    let mid = bytes.len() / 2;
                    bytes[mid] ^= 1;
                    fs::write(&path, &bytes).unwrap();
                    assert!(matches!(
                        read_factor(relocated.path()),
                        Err(FactorError::ParquetHashMismatch)
                    ));
                    bytes[mid] ^= 1;
                    fs::write(path, bytes).unwrap();
                }
            }
        }
    }
}

#[test]
fn g33_factor_store_future_perturbation_and_single_signal_replay() {
    for (calendar, symbols) in TRACKS {
        let t = closes(calendar);
        let (earlier, _) = snapshot(symbols, &t, t[3]);
        let (data, policy) = snapshot(symbols, &t, t[5]);
        let aligned = data.align(&policy, &t).unwrap();
        for (i, symbol) in symbols.iter().enumerate() {
            let name = if *symbol == "BTC" { "walcl" } else { "vix3m" };
            let key = SeriesKey {
                series_id: name.into(),
                entity_id: Some((*symbol).into()),
            };
            let values = aligned[&key].iter().map(|p| p.value).collect::<Vec<_>>();
            let inputs = BTreeMap::from([(name.to_owned(), values)]);
            let causal = verify_future_perturbation_invariance(&t, &inputs, t[1], |x| {
                Ok(period_diff(&x[name], 1).unwrap())
            })
            .unwrap();
            assert_eq!(causal[0], None);
            assert_eq!(causal[1].map(f64::to_bits), Some(0_f64.to_bits()));
            let leaky = verify_future_perturbation_invariance(&t, &inputs, t[1], |x| {
                let mut lead = x[name].clone();
                lead.rotate_left(1);
                Ok(lead)
            });
            assert!(
                matches!(leaky, Err(FactorError::LookAhead { decision_ts, cutoff_ts })
                if decision_ts == t[1] && cutoff_ts == t[1])
            );

            for (spec, expected) in cases(calendar, symbol, i as f64) {
                let dir = tempfile::tempdir_in(WORKSPACE).unwrap();
                let sealed = seal_factor(dir.path(), &spec, &data, &policy, &t).unwrap();
                assert!(replay_signal(dir.path(), &earlier, t[1]).is_err());
                assert!(replay_signal(dir.path(), &data, t[1] + 1).is_err());
                for (j, &decision) in t.iter().enumerate() {
                    let replayed = replay_signal(dir.path(), &data, decision).unwrap();
                    assert_eq!(bits(&replayed), bits(&sealed.rows[j]));
                    assert_eq!(
                        replayed.value.map(f64::to_bits),
                        expected[j].map(f64::to_bits),
                        "{} row {j}",
                        spec.factor_id
                    );
                }
            }
        }
    }
}
