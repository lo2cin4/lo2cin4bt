//! Wave 4. Synthetic prices and publication data on the actual session clocks.
use approx::assert_abs_diff_eq;
use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray,
};
use lo2cin4bt_core::{
    factor_store::{seal_factor, FactorSpec, FactorTemplate},
    ml_alpha::*,
    pit_pipeline::{read_pit_parquet, PitManifest, PitVersion, SeriesKey, SeriesPolicy},
    static_exchange_calendars::{static_sessions_in_range, StaticCalendarId, StaticSessionWindow},
};
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    path::Path,
    process::Command,
    sync::Arc,
};

const TRACKS: [(StaticCalendarId, &[&str]); 2] = [
    (StaticCalendarId::Crypto247, &["BTC"]),
    (StaticCalendarId::Xnys, &["QQQ", "SPY", "TLT", "GLD"]),
];
const WORKSPACE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../workspace");
fn sessions(calendar: StaticCalendarId) -> Vec<StaticSessionWindow> {
    static_sessions_in_range(
        calendar,
        "2024-02-01".parse().unwrap(),
        "2024-07-15".parse().unwrap(),
    )
    .unwrap()
    .into_iter()
    .take(96)
    .collect()
}

#[test]
fn g36_triple_barrier_purged_cpcv_zero_overlap() {
    let spans = [
        Span { t0: 0, t1: 2 },
        Span { t0: 1, t1: 3 },
        Span { t0: 2, t1: 2 },
    ];
    let u = sample_uniqueness(&spans).unwrap();
    assert_eq!(u.concurrency, [1, 2, 3, 1]);
    for (actual, expected) in u.average.iter().zip([11. / 18., 11. / 18., 1. / 3.]) {
        assert_abs_diff_eq!(*actual, expected, epsilon = 1e-14);
    }
    let draws = sequential_bootstrap(&spans, 64, 913).unwrap();
    // After drawing the singleton, weights for draw two are 5/6, 5/6, 1/2.
    assert_eq!(
        draws[..16],
        [2, 1, 0, 1, 2, 0, 0, 1, 0, 1, 1, 1, 0, 1, 2, 0]
    );
    assert_eq!(draws, sequential_bootstrap(&spans, 64, 913).unwrap());
    assert_ne!(draws, sequential_bootstrap(&spans, 64, 914).unwrap());
    assert_eq!(draws.iter().copied().collect::<BTreeSet<_>>().len(), 3);
    for (calendar, symbols) in TRACKS {
        let grid = sessions(calendar);
        let prices = [100., 105., 100., 101., 102., 97., 99.];
        let closes: Vec<_> = grid
            .iter()
            .zip(prices)
            .map(|(s, p)| (s.close_utc.timestamp_nanos_opt().unwrap(), p))
            .collect();
        let labels = triple_barrier_labels(&closes, 0.05, 0.04, 2).unwrap();
        assert_eq!(labels.len(), 5);
        for (i, (label, end)) in [(1, 1), (-1, 2), (0, 4), (0, 5), (-1, 5)]
            .into_iter()
            .enumerate()
        {
            let r = labels[i];
            assert_eq!(
                (r.label, r.span, r.t1),
                (label, Span { t0: i, t1: end }, closes[end].0)
            );
            assert_eq!(r.realized_return, prices[end] / prices[i] - 1.);
        }
        let intervals: Vec<_> = (0..90)
            .flat_map(|i| {
                (0..symbols.len()).map(move |j| Span {
                    t0: i,
                    t1: i + (i + j) % 5,
                })
            })
            .collect();
        let kfold = purged_kfold_splits(&intervals, 6, 3).unwrap();
        let cv = cpcv_splits(&intervals, 6, 2, 3).unwrap();
        assert_eq!((kfold.len(), cv.splits.len(), cv.paths.len()), (6, 15, 5));
        assert_eq!(
            cv.splits
                .iter()
                .map(|s| &s.test)
                .collect::<BTreeSet<_>>()
                .len(),
            15
        );
        for split in kfold.iter().chain(&cv.splits) {
            assert!(!split.train.is_empty());
            for (i, a) in intervals.iter().enumerate() {
                let eligible = split.test.iter().all(|&j| {
                    let b = intervals[j];
                    a.t1 < b.t0 || a.t0 > b.t1 + 3
                });
                assert_eq!(eligible, split.train.binary_search(&i).is_ok());
            }
            for chunk in split.test.chunks_exact(symbols.len()) {
                assert_eq!(chunk[0] % symbols.len(), 0);
                assert!(chunk
                    .iter()
                    .all(|&i| intervals[i].t0 == intervals[chunk[0]].t0));
            }
        }
        let predictions = cv
            .splits
            .iter()
            .enumerate()
            .map(|(id, s)| s.test.iter().map(|&i| (1000 * id + i) as f64).collect())
            .collect::<Vec<_>>();
        let paths = cv.reconstruct(&predictions).unwrap();
        for i in 0..intervals.len() {
            let expected: BTreeSet<_> = cv
                .splits
                .iter()
                .enumerate()
                .filter(|(_, s)| s.test.contains(&i))
                .map(|(id, _)| 1000 * id + i)
                .collect();
            assert_eq!(expected.len(), 5);
            assert_eq!(
                paths.iter().map(|p| p[i] as usize).collect::<BTreeSet<_>>(),
                expected
            );
        }
        let three = cpcv_splits(&intervals, 6, 3, 3).unwrap();
        assert_eq!((three.splits.len(), three.paths.len()), (20, 10));
    }
}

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

#[test]
fn g37_rust_gbdt_meta_labeling_mdi_mda_sfi_and_dsr_pbo() {
    // Balanced factorial design. The second feature is independent of y.
    let x: Vec<_> = (0..240)
        .map(|i| {
            vec![
                if i % 2 == 0 { 1. } else { -1. },
                ((i / 2 * 17) % 10) as f64,
            ]
        })
        .collect();
    let spans: Vec<_> = (0..240).map(|i| Span { t0: i, t1: i + 1 }).collect();
    let splits = purged_kfold_splits(&spans, 6, 2).unwrap();
    for spec in [
        ModelSpec::Ridge { l2: 1. },
        ModelSpec::Lasso { l1: 0.1 },
        ModelSpec::Logistic { l2: 1. },
        tree(Objective::Regression),
        tree(Objective::Binary),
    ] {
        let y: Vec<_> = x
            .iter()
            .map(|r| {
                if spec.is_classifier() {
                    (1. + r[0]) / 2.
                } else {
                    r[0]
                }
            })
            .collect();
        let imp = feature_importance(&spec, &x, &y, None, &splits, 77).unwrap();
        if matches!(spec, ModelSpec::Gbdt(_)) {
            assert!(imp.mdi[0] > 0.99 && imp.mdi[0] > imp.mdi[1]);
        }
        assert!(
            imp.mda[0] > imp.mda[1] + 0.1 && imp.sfi[0] > imp.sfi[1] + 0.1,
            "{imp:?}"
        );
    }

    // Train a primary on a separate early block, then freeze its directions.
    // A feature unknown to the primary predicts when the trade fails.
    let primary = Model::fit(
        &ModelSpec::Ridge { l2: 1. },
        &[vec![-1.], vec![1.]],
        &[-1., 1.],
        None,
    )
    .unwrap();
    let trades: Vec<_> = (10..240)
        .map(|i| {
            let side = if primary
                .predict(&[if i % 4 < 2 { 1. } else { -1. }])
                .unwrap()
                > 0.
            {
                1
            } else {
                -1
            };
            MetaSample {
                features: &x[i],
                span: spans[i],
                side,
                trained_through: 5,
                realized_return: side as f64 * x[i][0] * 0.01,
            }
        })
        .collect();
    let classifier = ModelSpec::Logistic { l2: 1. };
    let meta = fit_meta(&classifier, &trades[..106], 120, 2).unwrap();
    let mut kept = 0;
    let mut wins = 0;
    for t in &trades[110..] {
        let p = meta.predict(t.features, t.side, t.span.t0).unwrap();
        if p > 0.5 {
            kept += 1;
            wins += usize::from(t.realized_return * t.side as f64 > 0.);
        }
    }
    let primary_wins = trades[110..]
        .iter()
        .filter(|t| t.realized_return * t.side as f64 > 0.)
        .count();
    assert_eq!((primary_wins, kept, wins), (60, 60, 60));
    assert!(wins * trades[110..].len() > primary_wins * kept);
    assert!(fit_meta(&classifier, &trades[..110], 120, 2).is_err());
    let mut bad = trades;
    bad[0].trained_through = bad[0].span.t0;
    assert!(fit_meta(&classifier, &bad[..106], 120, 2).is_err());
    assert_eq!(bet_size(-1, 0.86, Some(4)).unwrap(), -0.75);
    assert_eq!(bet_size(1, 0.25, None).unwrap(), -0.5);

    // Independent standard normal quadrature. Sample SR=0.429197537639476,
    // skew=0.362235369269308, full kurtosis=2.138504155124653.
    let r = [-0.02, -0.01, 0.01, 0.02, 0.05, 0.01, 0.03, -0.01];
    assert_abs_diff_eq!(psr(&r, 0.).unwrap(), 0.884736230742577, epsilon = 1e-12);
    assert_abs_diff_eq!(
        dsr(&r, 10, 0.09).unwrap(),
        0.451991030828486,
        epsilon = 1e-12
    );
    assert_eq!(psr(&[-1., 1., -1., 1.], 0.), Some(0.5));
    assert_eq!(psr(&[0.1; 20], 0.), None);
    assert_eq!(dsr(&r[..3], 2, 0.1), None);
    assert_eq!(dsr(&r, 1, 0.1), None);
    assert_eq!(dsr(&r, 2, 0.), None);
    assert_eq!(dsr(&[1.; 20], 5, 0.1), None);
    let stable: Vec<_> = (0..8)
        .map(|i| vec![1. + (i % 2) as f64, -2. + (i % 2) as f64])
        .collect();
    let mut reversed = stable.clone();
    for row in &mut reversed[4..] {
        row.reverse();
    }
    assert_eq!(cscv_pbo(&stable, 4), Some(0.));
    assert_eq!(cscv_pbo(&reversed, 2), Some(1.));
    assert_eq!(cscv_pbo(&[], 2), None);
    assert_eq!(cscv_pbo(&vec![vec![1., 1.]; 8], 4), None);
    let q = fdr_bh(&[0.04, 0.01, 0.03, 0.2]).unwrap();
    for (v, expected) in q.iter().zip([0.16 / 3., 0.04, 0.16 / 3., 0.2]) {
        assert_abs_diff_eq!(*v, expected, epsilon = 1e-14);
    }
    assert_eq!(fdr_bh(&[f64::NAN]), None);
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

fn request(root: &Path, calendar: StaticCalendarId, symbols: &[&str]) -> ResearchRequest {
    let grid = sessions(calendar);
    let times: Vec<_> = grid
        .iter()
        .map(|s| s.close_utc.timestamp_nanos_opt().unwrap())
        .collect();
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
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let path = root.join("pit.parquet");
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let data = read_pit_parquet(&path).unwrap();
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
            seal_factor(&dir, &spec, &data, &manifest, &times).unwrap();
            dirs.push(dir);
        }
        factors.insert(symbol.to_owned(), dirs);
    }
    ResearchRequest {
        signal_id: "wave4".into(),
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
            holdout_start_ts: times[80],
        },
        trial_count: 12,
        vault_dir: root.join("vault"),
        execution: Execution {
            starting_equity: 10000.,
            transaction_cost: 0.001,
            slippage: 0.0005,
            allocation: Allocation::LongBets,
        },
    }
}

#[test]
fn vault_survives_restart_and_only_one_consumer_can_claim_the_holdout() {
    let dir = tempfile::tempdir_in(WORKSPACE).unwrap();
    let seal = HoldoutSeal {
        dataset_sha256: "1".repeat(64),
        holdout_start_ts: 500,
    };
    let first = HoldoutVault::seal(dir.path(), seal.clone()).unwrap();
    let second = HoldoutVault::seal(dir.path(), seal.clone()).unwrap();
    let changed = HoldoutSeal {
        holdout_start_ts: 501,
        ..seal.clone()
    };
    assert!(HoldoutVault::seal(dir.path(), changed).is_err());
    let barrier = std::sync::Barrier::new(2);
    let successes = std::thread::scope(|scope| {
        let handles = [first, second].map(|vault| {
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                vault.open_once("a".repeat(64), 4).is_ok()
            })
        });
        handles
            .into_iter()
            .filter_map(|h| h.join().unwrap().then_some(()))
            .count()
    });
    assert_eq!(successes, 1);
    assert!(HoldoutVault::seal(dir.path(), seal).is_err());
}

#[test]
fn score_only_ranks_without_meta_or_lookahead() {
    let dir = tempfile::tempdir_in(WORKSPACE).unwrap();
    let mut req = request(dir.path(), StaticCalendarId::Xnys, TRACKS[1].1);
    req.model = ModelSpec::Ridge { l2: 1. };
    req.meta = None;
    req.bet_steps = None;
    req.execution.allocation = Allocation::TopPositive(1);
    let path = dir.path().join("scores");
    let study = discover_and_backtest(&req, &path).unwrap();
    let table = read_signal(&path).unwrap();
    assert!(table
        .rows
        .iter()
        .all(|r| r.meta_prob.is_none() && r.bet_size.is_none()));
    assert_eq!(table.rows[0].fold_id, 0);
    assert!(study.backtest.active_rebalances > 0);
    assert!(study.backtest.events[..66].iter().all(|e| e.turnover == 0.));
    for (i, rows) in table.rows.chunks_exact(4).enumerate() {
        let open = &study.backtest.events[2 * (33 + i)];
        let best = rows.iter().map(|r| r.score).reduce(f64::max).unwrap();
        if best > 0. {
            let chosen = rows.iter().find(|r| r.score == best).unwrap();
            assert_eq!(open.target_weights[&chosen.symbol], 1.);
        } else {
            assert_eq!(open.gross_exposure, 0.);
        }
    }
    // A shock to a development label can affect a later fit, never the
    // prediction block that contains the shock or any preceding score.
    let mut shocked = req.clone();
    shocked.vault_dir = dir.path().join("shock-vault");
    let bar = &mut shocked.market.bars.get_mut("SPY").unwrap()[48];
    bar.close = bar.open * 1.5;
    let other = dir.path().join("shock");
    discover_and_backtest(&shocked, &other).unwrap();
    let after = read_signal(&other).unwrap();
    let cut = table.rows.partition_point(|row| row.fold_id < 2);
    assert_eq!(table.rows[..cut], after.rows[..cut]);
    assert_ne!(table.rows[cut..], after.rows[cut..]);
}

#[test]
fn g38_end_to_end_pit_factor_ml_signal_to_backtest_handoff() {
    for (calendar, symbols) in TRACKS {
        let dir = tempfile::tempdir_in(WORKSPACE).unwrap();
        let root = dir.path();
        let req = request(root, calendar, symbols);
        let file = root.join("study.json");
        fs::write(&file, serde_json::to_vec(&req).unwrap()).unwrap();
        let signal = root.join("alpha");
        let cli = Command::new(env!("CARGO_BIN_EXE_engine_service_cli"))
            .arg("ml-alpha")
            .arg(&file)
            .arg(&signal)
            .output()
            .unwrap();
        assert!(
            cli.status.success(),
            "{}",
            String::from_utf8_lossy(&cli.stderr)
        );
        let out: serde_json::Value = serde_json::from_slice(&cli.stdout).unwrap();
        assert_eq!(out["factor_eval"].as_array().unwrap().len(), 2);
        assert!(
            out["factor_eval"][0]["decay"][0]["pearson"]["count"]
                .as_u64()
                .unwrap()
                > 0
        );
        assert_eq!(out["manifest"]["schema_version"], "alpha_signal.v1");
        assert_eq!(out["manifest"]["model_hash"], out["receipt"]["model_hash"]);
        assert_eq!(out["manifest"]["holdout_sealed"], true);
        assert!(req.vault_dir.join("holdout_receipt.json").is_file());
        let retry = discover_and_backtest(&req, &root.join("retry")).unwrap_err();
        assert!(retry.to_string().contains("already consumed"));
        let moved = root.join("relocated");
        fs::rename(&signal, &moved).unwrap();
        let table = read_signal(&moved).unwrap();
        assert_eq!(table.manifest.row_count, 51 * symbols.len());
        assert_eq!(table.rows.last().unwrap().fold_id, 4);
        assert_eq!(table.manifest.source.factor_hashes.len(), symbols.len());
        for row in &table.rows {
            assert_eq!(row.available_ts, row.decision_ts);
            let side = if row.score >= 0. { 1 } else { -1 };
            assert_eq!(
                row.bet_size,
                Some(bet_size(side, row.meta_prob.unwrap(), req.bet_steps).unwrap())
            );
        }
        let bt = backtest_signal(&moved, &req.market, &req.execution).unwrap();
        assert_eq!(
            out["backtest"]["result_validation"]["result_hash"],
            bt.result_validation.result_hash
        );
        assert!(bt.result_validation.errors.is_empty() && !bt.result_validation.checks.is_empty());
        assert!(bt.active_rebalances > 0);
        assert!(bt.events[..90].iter().all(|e| e.turnover == 0.));
        for event in &bt.events {
            assert_abs_diff_eq!(
                event.trade_cost,
                event.equity_before_trade * event.turnover * 0.0015,
                epsilon = 1e-9
            );
            if event.phase == "close" {
                assert_eq!(event.gross_exposure, 0.);
            }
        }
        let mut reduced = req.execution.clone();
        reduced.slippage = 0.;
        let fees_only = backtest_signal(&moved, &req.market, &reduced).unwrap();
        reduced.transaction_cost = 0.;
        let free = backtest_signal(&moved, &req.market, &reduced).unwrap();
        assert!(
            free.final_equity > fees_only.final_equity && fees_only.final_equity > bt.final_equity
        );

        // One signal at the next open vs one nanosecond late. The next
        // overnight gap belongs to neither trade once the horizon expires.
        let grid = sessions(calendar);
        let mut row = table.rows[0].clone();
        row.available_ts = grid[45].open_utc.timestamp_nanos_opt().unwrap();
        row.bet_size = Some(1.);
        let check = |name: &str, row: &SignalRow| {
            let path = root.join(name);
            seal_signal(
                &path,
                table.manifest.source.clone(),
                std::slice::from_ref(row),
            )
            .unwrap();
            backtest_signal(&path, &req.market, &reduced)
        };
        let on_time = check("on-time", &row).unwrap();
        assert_eq!(on_time.events[90].gross_exposure, 1.);
        assert_eq!(on_time.events[91].gross_exposure, 0.);
        assert_eq!(on_time.events[92].portfolio_return, 0.);
        assert_eq!(on_time.active_rebalances, 2);
        row.available_ts += 1;
        assert_eq!(check("late", &row).unwrap().active_rebalances, 0);
        row.fold_id = 0;
        assert!(check("invalid-fold", &row).is_err());
        row.decision_ts = grid[10].close_utc.timestamp_nanos_opt().unwrap();
        row.available_ts = row.decision_ts;
        row.horizon_end_ts = grid[11].close_utc.timestamp_nanos_opt().unwrap();
        assert!(check("inside-warmup", &row).is_err());
        row.available_ts = row.decision_ts - 1;
        assert!(seal_signal(&root.join("early"), table.manifest.source.clone(), &[row]).is_err());

        // Change all reserved outcomes. Neither fitted models nor any
        // primary/meta predictions may change, even in the frozen tail.
        let mut changed = req.clone();
        changed.vault_dir = root.join("perturbation-vault");
        for bars in changed.market.bars.values_mut() {
            for bar in &mut bars[80..] {
                bar.close = bar.open * 1.25;
            }
        }
        assert!(backtest_signal(&moved, &changed.market, &req.execution).is_err());
        let other = root.join("perturbed");
        let study = discover_and_backtest(&changed, &other).unwrap();
        assert_eq!(
            study.manifest.source.model_hash,
            table.manifest.source.model_hash
        );
        assert_eq!(read_signal(&other).unwrap().rows, table.rows);

        let metadata = moved.join("signal_manifest.json");
        let original = fs::read(&metadata).unwrap();
        let mut damaged = original.clone();
        let pos = damaged.windows(5).position(|w| w == b"wave4").unwrap();
        damaged[pos] ^= 1;
        fs::write(&metadata, damaged).unwrap();
        assert!(read_signal(&moved).is_err());
        fs::write(&metadata, original).unwrap();
        let part = moved.join(&table.manifest.parquet_relative_path);
        let mut bytes = fs::read(&part).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 1;
        fs::write(part, bytes).unwrap();
        let error = backtest_signal(&moved, &req.market, &req.execution).unwrap_err();
        assert!(error.to_string().contains("SHA-256 mismatch"));
    }
}
