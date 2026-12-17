//! Wave 3. Real session grids and P1 templates, deterministic synthetic data.
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray,
};
use lo2cin4bt_core::{
    factor_eval::*,
    factor_store::{read_factor, seal_factor, FactorRow, FactorSpec, FactorTemplate},
    pit_pipeline::{read_pit_parquet, PitManifest, PitVersion, SeriesKey, SeriesPolicy},
    static_exchange_calendars::{static_sessions_in_range, StaticCalendarId},
    statistics::correlation,
};
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use std::{fs::File, sync::Arc};

const WORKSPACE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../workspace");
const ETFS: [&str; 4] = ["QQQ", "SPY", "TLT", "GLD"];
// Three permutations of 1..16 and one last close.
const BTC: [i32; 49] = [
    5, 14, 13, 7, 1, 11, 4, 9, 8, 6, 16, 12, 3, 10, 2, 15, 7, 13, 9, 15, 2, 6, 14, 8, 3, 1, 4, 16,
    5, 12, 11, 10, 1, 12, 7, 5, 3, 10, 14, 15, 8, 11, 9, 4, 2, 13, 6, 16, 5,
];

fn near(actual: f64, expected: f64) {
    assert!((actual - expected).abs() < 1e-10, "{actual} != {expected}");
}

fn grid(calendar: StaticCalendarId, n: usize) -> Vec<i64> {
    let sessions = static_sessions_in_range(
        calendar,
        "2024-03-01".parse().unwrap(),
        "2024-05-01".parse().unwrap(),
    )
    .unwrap();
    sessions[..n]
        .iter()
        .map(|s| s.close_utc.timestamp_nanos_opt().unwrap())
        .collect()
}

// Each synthetic PIT leg is released exactly at the corresponding close.
// Seal and reopen the factor, so no test bypasses the Wave 2 admission gate.
fn p1(symbol: &str, t: &[i64], name: &str, signal: &[f64]) -> Vec<FactorRow> {
    let n = t.len();
    let plus = |offset: f64| signal.iter().map(|x| x + offset).collect::<Vec<_>>();
    let (calendar, template, legs) = match name {
        "liquidity" => (
            StaticCalendarId::Crypto247,
            FactorTemplate::UsdNetLiquidity {
                walcl_scale: 1.,
                treasury_cash_scale: 1.,
                on_rrp_scale: 1.,
            },
            vec![
                ("walcl", plus(300.)),
                ("treasury_cash", vec![200.; n]),
                ("on_rrp", vec![100.; n]),
            ],
        ),
        "take_rate" => (
            StaticCalendarId::Crypto247,
            FactorTemplate::Ratio {
                numerator: "protocol_revenue".into(),
                denominator: "protocol_fees".into(),
            },
            vec![
                ("protocol_revenue", signal.to_vec()),
                ("protocol_fees", vec![1.; n]),
            ],
        ),
        "vol" | "credit" => {
            let (a, b) = if name == "vol" {
                ("vix3m", "vix")
            } else {
                ("hy_oas", "ig_oas")
            };
            (
                StaticCalendarId::Xnys,
                FactorTemplate::Spread {
                    left: a.into(),
                    right: b.into(),
                },
                vec![(a, plus(20.)), (b, vec![20.; n])],
            )
        }
        _ => unreachable!(),
    };
    let rows = n * legs.len();
    let clocks: ArrayRef =
        Arc::new(TimestampNanosecondArray::from(t.repeat(legs.len())).with_timezone("UTC"));
    let days = t
        .iter()
        .map(|&ts| (ts / 86_400_000_000_000) as i32)
        .collect::<Vec<_>>();
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "series_id",
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|i| legs[i / n].0),
            )),
        ),
        ("entity_id", Arc::new(StringArray::from(vec![symbol; rows]))),
        (
            "obs_date",
            Arc::new(Date32Array::from(days.repeat(legs.len()))),
        ),
        ("released_at", clocks.clone()),
        ("first_seen_at", clocks.clone()),
        ("available_at", clocks),
        ("revision_seq", Arc::new(Int64Array::from(vec![1; rows]))),
        ("is_final", Arc::new(BooleanArray::from(vec![true; rows]))),
        (
            "value",
            Arc::new(Float64Array::from_iter_values(
                (0..rows).map(|i| legs[i / n].1[i % n]),
            )),
        ),
    ];
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let tmp = tempfile::tempdir_in(WORKSPACE).unwrap();
    let path = tmp.path().join("pit.parquet");
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let source = read_pit_parquet(&path).unwrap();
    let policy = PitManifest {
        schema_version: PitVersion::V1,
        source_sha256: source.source_sha256().into(),
        series: legs
            .iter()
            .map(|(id, _)| {
                (
                    (*id).into(),
                    SeriesPolicy {
                        ffill_limit: 0,
                        lag_days: None,
                        allow_zero_streak: true,
                        breakpoints: vec![],
                    },
                )
            })
            .collect(),
    };
    let spec = FactorSpec {
        factor_id: format!("{symbol}_{name}"),
        clock: calendar.as_str().into(),
        unit: "synthetic".into(),
        version: "1".into(),
        stationarity_params: Default::default(),
        expression_or_template: template,
        inputs: legs
            .iter()
            .map(|(id, _)| {
                (
                    (*id).into(),
                    SeriesKey {
                        series_id: (*id).into(),
                        entity_id: Some(symbol.into()),
                    },
                )
            })
            .collect(),
    };
    let root = tmp.path().join("factor");
    seal_factor(&root, &spec, &source, &policy, t).unwrap();
    read_factor(&root).unwrap().rows
}

struct Track {
    symbol: &'static str,
    factor: Vec<FactorRow>,
    closes: Vec<(i64, Option<f64>)>,
}

impl Track {
    fn asset(&self) -> Asset<'_> {
        Asset {
            symbol: self.symbol,
            factor: &self.factor,
            closes: &self.closes,
        }
    }
}

fn prices(t: &[i64], returns: impl Fn(usize) -> f64) -> Vec<(i64, Option<f64>)> {
    let mut price = 100.;
    t.iter()
        .enumerate()
        .map(|(i, &ts)| {
            let close = price;
            price *= 1. + returns(i);
            (ts, Some(close))
        })
        .collect()
}

fn btc(name: &str) -> Track {
    let t = grid(StaticCalendarId::Crypto247, BTC.len());
    let signal: Vec<_> = BTC
        .iter()
        .map(|&x| {
            // Transpose and reverse one axis of a 4x4 grid. Every noise
            // quartile meets every return quartile once, with zero rank IC.
            let i = x - 1;
            if name == "liquidity" {
                x as f64
            } else {
                (4 * (i % 4) + 4 - i / 4) as f64
            }
        })
        .collect();
    Track {
        symbol: "BTC",
        factor: p1("BTC", &t, name, &signal),
        closes: prices(&t, |i| (2 * BTC[i] - 17) as f64 / 1024.),
    }
}

fn panel(name: &str) -> Vec<Track> {
    let t = grid(StaticCalendarId::Xnys, 13);
    ETFS.iter()
        .enumerate()
        .map(|(i, &symbol)| {
            let rank = |j: usize| ((i + j) % 4 + 1) as f64;
            let signal: Vec<_> = (0..t.len())
                .map(|j| {
                    if name == "credit" && j >= 8 {
                        -rank(j)
                    } else {
                        rank(j)
                    }
                })
                .collect();
            Track {
                symbol,
                factor: p1(symbol, &t, name, &signal),
                closes: prices(&t, |j| (2. * rank(j) - 5.) / 1024.),
            }
        })
        .collect()
}

fn config(mode: Mode) -> EvalConfig {
    EvalConfig {
        mode,
        horizons: vec![1, 5, 10],
        min_samples: if mode == Mode::CrossSectional { 4 } else { 16 },
        quantiles: 4,
        adf_lags: 0,
        kpss_lags: 1,
    }
}

const TS: Mode = Mode::TimeSeries { block_size: 16 };

#[test]
fn unavailable_outcomes_cannot_change_the_portfolio_or_the_decision_clock() {
    let mut tracks = panel("vol");
    for track in &mut tracks {
        track.factor.truncate(2);
        track.closes.truncate(2);
    }
    let mut cfg = config(Mode::CrossSectional);
    cfg.quantiles = 2;
    cfg.min_samples = 3;
    let score = |tracks: &[Track]| {
        let assets: Vec<_> = tracks.iter().map(Track::asset).collect();
        evaluate(&assets, &cfg, None)
    };
    let baseline = score(&tracks).unwrap();
    near(
        baseline.decay[0].quantiles.as_ref().unwrap().spread,
        4. / 1024.,
    );
    // GLD is the highest-ranked asset. Its outcome is unknown, so no
    // re-sorting the remaining three into new portfolios is allowed.
    tracks[3].closes[1].1 = None;
    let partial = score(&tracks).unwrap();
    near(partial.decay[0].spearman.mean.unwrap(), 1.);
    assert!(partial.decay[0].quantiles.is_none());
    assert!(partial.decay[1].pearson.mean.is_none());
    tracks[2].closes[1].1 = Some(f64::INFINITY);
    assert!(score(&tracks).unwrap().decay[0].pearson.mean.is_none());
    tracks[0].closes[1].0 += 1;
    assert!(score(&tracks).is_err());
    tracks[0].closes[1].0 -= 1;
    tracks[0].factor[0].visible_ts = Some(tracks[0].factor[0].decision_ts + 1);
    assert!(score(&tracks).is_err());
}

#[test]
fn missing_degenerate_and_singular_inputs_do_not_create_statistics() {
    let x = [1., 4., 2., 5., 3., 6.];
    let y = [2., 1., 2., 3., 4., 7.];
    let z = [1., 4., f64::INFINITY, 5., f64::NAN, 6.];
    let matrix = correlation_matrix(&[&x, &y, &z], 5).unwrap();
    assert_eq!(matrix.counts[2], [4, 4, 4]);
    assert!(matrix.pearson[1][2].is_none() && matrix.spearman[2][0].is_none());
    assert!(matrix.spearman[0][1].is_some());
    assert!(variance_inflation_factors(&[&x, &z], 4).is_none());
    assert!(partial_correlation(&x, &y, &x, 6).is_none());
    assert!(orthogonalize(&x, &[&y, &y], 6, 5).is_none());
    assert!(orthogonalize(&x, &[&y], 4, 5).is_none());
    assert!(granger_f_test(&x, &x, 1, 4).is_none());
    assert!(granger_f_test(&x, &y, 1, 6).is_none());
    assert!(granger_f_test(&x, &y, usize::MAX, 2).is_none());
    assert!(kpss_level_statistic(&[0.1; 6], 1, 6).is_none());
    assert!(kpss_level_statistic(&x, 6, 6).is_none());
    let mut alpha = btc("liquidity");
    alpha.factor[20].value = None;
    let report = evaluate(&[alpha.asset()], &config(TS), None).unwrap();
    assert!(report.stationarity["BTC"].adf_t.is_none());
    assert!(report.stationarity["BTC"].kpss_level.is_none());
    assert_eq!(report.decay[0].pearson.count, 2);
}

#[test]
fn g34_single_factor_ic_quantile_decay_and_fail_closed() {
    let cfg = config(TS);
    let alpha = btc("liquidity");
    let results = evaluate(&[alpha.asset()], &cfg, None).unwrap();
    assert_eq!(results.mode, TS);
    let decay = &results.decay;
    assert_eq!(
        decay.iter().map(|d| d.horizon).collect::<Vec<_>>(),
        [1, 5, 10]
    );
    // Spearman = 1 - sum(d^2)/680 for 16 untied observations. The two
    // full blocks have squared rank errors (512,450) and (386,472).
    for (d, count, rank, ic) in [
        (&decay[0], 3, 1., 1.),
        (&decay[1], 2, 199. / 680., 0.4032337878359204),
        (&decay[2], 2, 251. / 680., 0.4235963162345763),
    ] {
        assert_eq!(d.spearman.count, count);
        near(d.spearman.mean.unwrap(), rank);
        near(d.pearson.mean.unwrap(), ic);
        near(d.spearman.hit_rate.unwrap(), 1.);
    }
    assert!(decay[0].spearman.icir.is_none());
    assert!(decay[0].pearson.t_statistic.is_none());
    near(decay[1].spearman.std.unwrap(), 31. * 2f64.sqrt() / 680.);
    near(decay[1].spearman.icir.unwrap(), 199. / (31. * 2f64.sqrt()));
    near(decay[1].spearman.t_statistic.unwrap(), 199. / 31.);
    near(decay[1].pearson.icir.unwrap(), 12.531265639954459);
    let q = decay[0].quantiles.as_ref().unwrap();
    for (&v, k) in q.means.iter().zip([-12., -4., 4., 12.]) {
        near(v, k / 1024.);
    }
    near(q.spread, 24. / 1024.);
    near(q.monotonicity.unwrap(), 1.);
    near(decay[0].mutual_information_nats.unwrap(), 4f64.ln());
    near(
        results.lag_one_rank_autocorrelation.unwrap(),
        -0.1696078431372549,
    );
    near(results.top_quantile_turnover.unwrap(), 10. / 12.);
    near(
        results.stationarity["BTC"].adf_t.unwrap(),
        -8.04928736936777,
    );
    near(
        results.stationarity["BTC"].kpss_level.unwrap(),
        0.028294556546700114,
    );

    let mut noise = btc("take_rate");
    let control = evaluate(&[noise.asset()], &cfg, None).unwrap();
    near(control.decay[0].spearman.mean.unwrap(), 0.);
    near(control.decay[0].pearson.mean.unwrap(), 0.);
    near(control.decay[0].mutual_information_nats.unwrap(), 0.);
    // Preserve the clock, including nonfinite and missing values.
    for row in noise.factor.iter_mut().skip(15) {
        row.value = Some(f64::NAN);
    }
    let short = evaluate(&[noise.asset()], &cfg, None).unwrap();
    for d in short.decay {
        assert_eq!(d.pearson.count, 0);
        assert!(d.pearson.mean.is_none() && d.spearman.hit_rate.is_none());
        assert!(d.quantiles.is_none() && d.mutual_information_nats.is_none());
    }
    assert!(short.top_quantile_turnover.is_none() && short.lag_one_rank_autocorrelation.is_none());
    assert!(
        short.stationarity["BTC"].adf_t.is_none() && short.stationarity["BTC"].kpss_level.is_none()
    );

    let etfs = panel("vol");
    let assets: Vec<_> = etfs.iter().map(Track::asset).collect();
    let cs = config(Mode::CrossSectional);
    assert!(evaluate(&assets, &cfg, None).is_err());
    assert!(evaluate(&[alpha.asset()], &cs, None).is_err());
    let result = evaluate(&assets, &cs, None).unwrap();
    assert_eq!(result.mode, Mode::CrossSectional);
    let day = &result.decay[0];
    assert_eq!(day.spearman.count, 12);
    near(day.spearman.mean.unwrap(), 1.);
    near(day.quantiles.as_ref().unwrap().spread, 6. / 1024.);
    near(day.quantiles.as_ref().unwrap().monotonicity.unwrap(), 1.);
    near(result.top_quantile_turnover.unwrap(), 1.);
    near(result.lag_one_rank_autocorrelation.unwrap(), -0.2);
    let thin = evaluate(&assets[..3], &cs, None).unwrap();
    assert!(thin
        .decay
        .iter()
        .all(|d| d.pearson.mean.is_none() && d.quantiles.is_none()));
    assert!(thin.top_quantile_turnover.is_none());
}

#[test]
fn g35_cross_factor_hrp_vif_orthogonalization_and_regime_invariance() {
    // Orthogonal, zero-mean ETF return shocks. Cross-pair correlations
    // vanish. Corr(0,2) = 4/5 and Corr(1,3) = 3/5.
    let a = [1., -1., 1., -1., 1., -1., 1., -1.];
    let b = [1., 1., -1., -1., 1., 1., -1., -1.];
    let c = [1., 1., 1., 1., -1., -1., -1., -1.];
    let d = [1., -1., -1., 1., 1., -1., -1., 1.];
    let spy = b.map(|v| 2. * v);
    let tlt: [f64; 8] = std::array::from_fn(|i| 4. * a[i] + 3. * c[i]);
    let gld: [f64; 8] = std::array::from_fn(|i| 3. * b[i] + 4. * d[i]);
    let returns: [&[f64]; 4] = [&a, &spy, &tlt, &gld];
    let matrix = correlation_matrix(&returns, 8).unwrap();
    near(matrix.pearson[0][2].unwrap(), 0.8);
    near(matrix.spearman[0][2].unwrap(), 2. / 5f64.sqrt());
    let allocation = hrp(&returns, 8).unwrap();
    let (u, v, w) = (0.1_f64.sqrt(), 0.2_f64.sqrt(), 0.5_f64.sqrt());
    let expected = [[0., w, u, w], [w, 0., w, v], [u, w, 0., w], [w, v, w, 0.]];
    for (actual, row) in allocation.distances.iter().zip(expected) {
        for (&x, y) in actual.iter().zip(row) {
            near(x, y);
        }
    }
    assert_eq!(allocation.leaf_order, [0, 2, 1, 3]);
    for (m, (i, j, h)) in allocation
        .merges
        .iter()
        .zip([(0, 2, u), (1, 3, v), (4, 5, w)])
    {
        assert_eq!((m.left, m.right), (i, j));
        near(m.distance, h);
    }
    // IVP cluster variances (the shared 8/7 scale cancels).
    let left = 850. / 676.;
    let right = 4100. / 841.;
    let split = right / (left + right);
    let weights = [
        split * 25. / 26.,
        (1. - split) * 25. / 29.,
        split / 26.,
        (1. - split) * 4. / 29.,
    ];
    for (&actual, expected) in allocation.weights.iter().zip(weights) {
        near(actual, expected);
    }
    near(allocation.weights.iter().sum(), 1.);

    let vif = variance_inflation_factors(&[&a, &a, &b], 8).unwrap();
    assert_eq!(vif, [Vif::Collinear, Vif::Collinear, Vif::Finite(1.)]);
    let Vif::Finite(vif) = variance_inflation_factors(&[&a, &tlt], 8).unwrap()[0] else {
        panic!()
    };
    near(vif, 25. / 9.);
    let mut candidate: Vec<_> = (0..8).map(|i| 50. + 2. * a[i] + 3. * b[i] + c[i]).collect();
    candidate.extend([59., 53.]);
    let mut market = a.to_vec();
    market.extend([1., 0.]);
    let mut style = b.to_vec();
    style.extend([1., 1.]);
    let fit = orthogonalize(&candidate, &[&market, &style], 8, 8).unwrap();
    for control in [&a, &b] {
        near(correlation(&fit.training_residuals, control).unwrap(), 0.);
    }
    for (&actual, expected) in fit.training_residuals.iter().zip(c) {
        near(actual, expected);
    }
    near(fit.out_of_sample[0].unwrap(), 4.);
    near(fit.out_of_sample[1].unwrap(), 0.);
    market[9] = f64::NAN;
    candidate[9] = 1e80;
    let changed = orthogonalize(&candidate, &[&market, &style], 8, 8).unwrap();
    assert_eq!(changed.training_residuals, fit.training_residuals);
    assert_eq!(changed.out_of_sample, [fit.out_of_sample[0], None]);

    let x: [f64; 8] = std::array::from_fn(|i| a[i] + b[i]);
    let y: [f64; 8] = std::array::from_fn(|i| a[i] + 2. * b[i] + c[i]);
    let partial = partial_correlation(&x, &y, &b, 8).unwrap();
    near(partial.correlation, 1. / 2f64.sqrt());
    assert_eq!(partial.inference_label, "predictive_association_not_causal");
    let liquidity = btc("liquidity");
    let signal: Vec<_> = liquidity.factor.iter().map(|r| r.value.unwrap()).collect();
    // y[t] = 2*x[t-1] + x[t]. Exact RSS from Gram determinant ratios.
    let response = [
        5., 24., 41., 33., 15., 13., 26., 17., 26., 22., 28., 44., 27.,
    ];
    let test = granger_f_test(&signal[..13], &response, 1, 12).unwrap();
    let restricted = 16_097_484. / 16_884.;
    let full = 534_044_112. / 2_937_648.;
    near(test.f_statistic, 9. * (restricted - full) / full);
    assert_eq!((test.numerator_df, test.denominator_df), (1, 9));
    assert_eq!(test.inference_label, "predictive_association_not_causal");

    let states: Vec<_> = (0..49)
        .map(|i| if i < 16 { "bull" } else { "bear" })
        .collect();
    let result = evaluate(&[liquidity.asset()], &config(TS), Some(&states)).unwrap();
    let invariant = result.decay[0].regimes.as_ref().unwrap();
    assert_eq!(invariant.invariant, Some(true));
    near(invariant.worst_regime_ic.unwrap(), 1.);
    let regimes: Vec<_> = (0..13)
        .map(|i| if i < 8 { "low_vol" } else { "high_vol" })
        .collect();
    for (name, sign) in [("vol", 1.), ("credit", -1.)] {
        let tracks = panel(name);
        let assets: Vec<_> = tracks.iter().map(Track::asset).collect();
        let result = evaluate(&assets, &config(Mode::CrossSectional), Some(&regimes)).unwrap();
        let day = &result.decay[0];
        let check = day.regimes.as_ref().unwrap();
        near(check.by_regime["low_vol"].ic.unwrap(), 1.);
        near(check.by_regime["high_vol"].rank_ic.unwrap(), sign);
        near(
            check.by_regime["high_vol"].spread.unwrap(),
            sign * 6. / 1024.,
        );
        near(check.worst_regime_ic.unwrap(), sign);
        assert_eq!(check.invariant, Some(sign > 0.));
        assert_eq!(check.ic_sign_stable, Some(sign > 0.));
        assert_eq!(check.rank_ic_sign_stable, Some(sign > 0.));
        assert_eq!(check.spread_sign_stable, Some(sign > 0.));
        // No 10-session outcomes for high_vol. Abstain on consistency.
        assert!(result.decay[2]
            .regimes
            .as_ref()
            .unwrap()
            .invariant
            .is_none());
        if name == "credit" {
            near(day.spearman.mean.unwrap(), 1. / 3.);
            near(day.spearman.std.unwrap(), (32f64 / 33.).sqrt());
            near(day.spearman.hit_rate.unwrap(), 2. / 3.);
        }
    }
}
