//! One independent SplitMix64 stream per case. Reproduce with the law and case index.
#[path = "common/nav_source.rs"]
mod nav_source;

use lo2cin4bt_core::{
    cash_quantity::{
        CashQuantityReducer, EventEnvelope, ReducerConfig, ReducerEvent, ReducerIdentity,
        ScaleSpec, Side, ValuationSnapshot,
    },
    composition::{
        compose, periodic, AllocationMode, CompositionConfig, CompositionInput, ValuationMode,
        CONTRACT,
    },
    metrics::nav_performance,
    ml_alpha::{dsr, fdr_bh, psr},
    pit_pipeline::{align_pit, fracdiff_ffd, rolling_zscore, PitRow, SeriesPolicy},
    run_daily_rank_accounting,
    static_exchange_calendars::StaticCalendarId,
    AccountingConfig,
};
use nav_source::source;
use serde_json::json;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }

    fn index(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn uniform(&mut self, low: f64, high: f64) -> f64 {
        low + (high - low) * ((self.next() >> 11) as f64 / (1u64 << 53) as f64)
    }

    // Positive basis points from a random partition of 10,000.
    fn weights(&mut self) -> Vec<u32> {
        let n = 2 + self.index(7);
        let mut cuts = vec![0, 10_000];
        while cuts.len() <= n {
            let x = 1 + self.index(9999) as u32;
            if !cuts.contains(&x) {
                cuts.push(x);
            }
        }
        cuts.sort_unstable();
        cuts.windows(2).map(|w| w[1] - w[0]).collect()
    }
}

#[test]
fn money_conservation() {
    use periodic::{compare, PeriodicConfig, SessionSchedule, SourceKey};
    let times = [
        "2026-01-02T21:00:00Z",
        "2026-01-05T21:00:00Z",
        "2026-01-06T21:00:00Z",
    ]
    .map(|t| {
        t.parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap()
            .timestamp_millis()
    });
    for case in 0..256 {
        let mut rng = Rng(0xc100_0000 + case);
        let weights = rng.weights();
        let mask = 1 + rng.index((1 << weights.len()) - 2);
        let cash = |i: usize| mask & (1 << i) != 0;
        let mut replacements = Vec::new();
        let sources: Vec<_> = weights
            .iter()
            .enumerate()
            .map(|(i, &bps)| {
                let s = source(
                    &format!("S{i}"),
                    bps,
                    &times,
                    &[1., 1., rng.uniform(0.55, 1.65)],
                );
                if cash(i) {
                    replacements.push(SourceKey {
                        run_id: s.identity.run_id.clone(),
                        candidate_id: s.identity.candidate_id.clone(),
                    });
                }
                s
            })
            .collect();
        let bps = match case {
            0 => 0.,
            1 => 50.,
            _ => rng.uniform(0., 50.),
        };
        let config = PeriodicConfig {
            calendar_id: StaticCalendarId::Xnys,
            start_date: "2026-01-02".into(),
            end_date: "2026-01-06".into(),
            schedule: SessionSchedule::Explicit {
                dates: vec!["2026-01-05".into(), "2026-01-06".into()],
            },
            initial_capital: rng.uniform(100., 10_000.),
            rebalance_fee_bps: bps,
            risk_free_rate_annual: 0.,
            cash_replacements: replacements,
        };
        let rows = compare("paired", &config, &sources, &|| false)
            .unwrap()
            .report
            .sessions;
        assert_eq!(rows.len(), 3);
        assert!(rows[1].rebalance && rows[2].rebalance);
        for flat in [&rows[1].strategy, &rows[1].cash_control] {
            assert_eq!((flat.turnover, flat.fee, flat.cumulative_fee), (0., 0., 0.));
        }
        for (row, control) in [(&rows[2].strategy, false), (&rows[2].cash_control, true)] {
            assert_eq!(row.sleeves.len(), weights.len());
            assert!(row.turnover > 0.);
            let mut gross = 0.;
            let mut fees = 0.;
            for (i, s) in row.sleeves.iter().enumerate() {
                let exempt = control && cash(i);
                assert_eq!(s.fee_exempt, exempt);
                let growth = if exempt {
                    1.
                } else {
                    sources[i].observations[2].nav
                };
                let weight = f64::from(weights[i]) / 10_000.;
                gross += config.initial_capital * weight * growth;
                assert!((s.after_value - row.nav * weight).abs() < 1e-10);
                if exempt {
                    assert_eq!((s.nav, s.fee), (1., 0.));
                } else {
                    let fee = (s.before_value - s.after_value).abs() * bps / 10_000.;
                    assert!((s.fee - fee).abs() < 1e-10);
                    fees += fee;
                }
            }
            assert!((fees - row.fee).abs() < 1e-10);
            assert!(
                (row.nav + row.fee - gross).abs() < 1e-10,
                "case {case}, mask {mask:b}"
            );
        }
    }
}

// Two symbols per session. Scale only OHLC, keeping volume in shares.
#[derive(Clone, Copy)]
struct Bar {
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
}

impl Bar {
    fn random(rng: &mut Rng) -> Self {
        let open = rng.uniform(65., 135.);
        let close = open * rng.uniform(0.92, 1.08);
        Self {
            open,
            high: open.max(close) * 1.01,
            low: open.min(close) * 0.99,
            close,
            volume: rng.uniform(1000., 5000.),
        }
    }

    fn scale(self, k: f64) -> Self {
        Self {
            open: self.open * k,
            high: self.high * k,
            low: self.low * k,
            close: self.close * k,
            ..self
        }
    }
}

const DAYS: usize = 24;

fn ratios(bars: &[Bar], field: &str) -> Vec<f64> {
    let dates: Vec<_> = (1..=DAYS).map(|i| format!("2024-01-{i:02}")).collect();
    let col = |f: fn(&Bar) -> f64| bars.iter().map(f).collect::<Vec<_>>();
    let input = json!({
        "config":AccountingConfig::default(), "dates":dates, "symbols":["XLY","XLP"],
        "close":col(|b|b.close), "open":col(|b|b.open),
        "market_fields":{"open":col(|b|b.open),"high":col(|b|b.high),"low":col(|b|b.low),"volume":col(|b|b.volume)},
        "top_n":2, "rank_by":"ratio",
        "feature_specs":[{"name":"ratio","op":"cross_asset.ratio","numerator_symbol":"XLY","denominator_symbol":"XLP","field":field}]
    });
    let result = run_daily_rank_accounting(serde_json::from_value(input).unwrap()).unwrap();
    assert_eq!(result.result_validation.status, "valid");
    let rows = result.result_tables.holdings;
    assert_eq!(rows.len(), 2 * DAYS);
    rows.chunks_exact(2)
        .map(|day| {
            let score = day[0]["Score"].as_f64().unwrap();
            assert_eq!(score.to_bits(), day[1]["Score"].as_f64().unwrap().to_bits());
            score
        })
        .collect()
}

#[test]
fn future_mutations_preserve_every_historical_bit() {
    const DAY: i64 = 86_400_000_000_000;
    let grid: Vec<_> = (1..=DAYS as i64).map(|i| i * DAY).collect();
    let policy = SeriesPolicy {
        ffill_limit: 2,
        lag_days: None,
        allow_zero_streak: true,
        breakpoints: vec![],
    };
    for case in 0..208 {
        let mut rng = Rng(0xc200_0000 + case);
        let t = 13 + rng.index(DAYS - 14);
        let shock = t + 1 + rng.index(DAYS - t - 1);
        let mut rows: Vec<_> = grid
            .iter()
            .enumerate()
            .map(|(i, &ts)| PitRow {
                // A later revision of the same period must respect its own release.
                obs_date: chrono::DateTime::from_timestamp_nanos(ts - (i % 2) as i64 * DAY)
                    .date_naive(),
                released_at: Some(ts),
                first_seen_at: Some(ts),
                available_at: Some(ts),
                visible_ts: None,
                is_final: true,
                revision_seq: 1 + (i % 2) as u64,
                value: Some(rng.uniform(10., 100.)),
            })
            .collect();
        let mut bars: Vec<_> = (0..DAYS * 2).map(|_| Bar::random(&mut rng)).collect();
        let d = rng.uniform(0.2, 0.85);
        let evaluate = |rows: &[PitRow]| {
            let aligned = align_pit(rows, &grid, &policy).unwrap();
            let values: Vec<_> = aligned.iter().map(|p| p.value).collect();
            let ffd = fracdiff_ffd(&values, d, 0.02).unwrap();
            let factor = rolling_zscore(&ffd, 4).unwrap();
            (aligned, [values, ffd, factor])
        };
        let (before, features) = evaluate(&rows);
        let base = ratios(&bars, "close");
        rows[shock].value = Some(-9999.);
        let j = 2 * shock + rng.index(2);
        bars[j] = bars[j].scale(3.);
        let (after, changed) = evaluate(&rows);
        let shocked = ratios(&bars, "close");
        assert_eq!(&before[..=t], &after[..=t]);
        for (x, y) in features.iter().zip(&changed) {
            assert_eq!((x.len(), y.len()), (DAYS, DAYS));
            assert!(x[t].is_some());
            assert_ne!(x[shock], y[shock]);
            for i in 0..=t {
                assert_eq!(
                    x[i].map(f64::to_bits),
                    y[i].map(f64::to_bits),
                    "case {case}, day {i}"
                );
            }
        }
        assert_ne!(base[shock], shocked[shock]);
        for i in 0..=t {
            assert_eq!(
                base[i].to_bits(),
                shocked[i].to_bits(),
                "case {case}, day {i}"
            );
        }
    }
}

#[test]
fn price_scale_preserves_returns_risk_and_ratios() {
    for case in 0..160 {
        let mut rng = Rng(0xc400_0000 + case);
        let k = match case {
            0 => 0.05,
            1 => 500.,
            _ => rng.uniform(0.05, 500.),
        };
        let bars: Vec<_> = (0..2 * DAYS).map(|_| Bar::random(&mut rng)).collect();
        let scaled: Vec<_> = bars.iter().map(|b| b.scale(k)).collect();
        let equal =
            |x: f64, y: f64| assert!((x - y).abs() < 1e-11, "case {case}, k={k}, {x} vs {y}");
        for symbol in 0..2 {
            let stats = |series: &[Bar]| {
                let closes: Vec<_> = series
                    .iter()
                    .skip(symbol)
                    .step_by(2)
                    .map(|b| b.close)
                    .collect();
                nav_performance(&closes, (DAYS - 1) as f64 / 252., 252., 0.).unwrap()
            };
            let a = stats(&bars);
            let b = stats(&scaled);
            assert_eq!((a.returns.len(), b.returns.len()), (DAYS - 1, DAYS - 1));
            for (x, y) in a.returns.into_iter().zip(b.returns) {
                equal(x, y);
            }
            equal(a.sharpe, b.sharpe);
            equal(a.max_drawdown, b.max_drawdown);
        }
        let field = ["open", "high", "low", "close"][case as usize % 4];
        for (x, y) in ratios(&bars, field).into_iter().zip(ratios(&scaled, field)) {
            equal(x, y);
        }
    }
}

#[test]
fn forward_and_reverse_splits_preserve_marked_atoms() {
    for case in 0..160 {
        let mut rng = Rng(0xc300_0000 + case);
        let multiple = 2 + rng.index(19) as i64;
        let (num, den) = match case {
            0 => (1, 4),
            1 => (1, 10),
            2 => (4, 1),
            3 => (7, 1),
            _ if rng.index(2) == 0 => (multiple, 1),
            _ => (1, multiple),
        };
        // Choose exactly representable lots and ticks on both sides of the action.
        let qty = den * (1 + rng.index(1000) as i64);
        let price = num * (100 + rng.index(20_000) as i64);
        let identity = ReducerIdentity {
            execution_id: "exec".into(),
            candidate_id: "candidate".into(),
            account_id: "cash".into(),
            strategy_id: "split".into(),
            base_currency: "USD".into(),
            instrument: "ETF".into(),
        };
        let mut book = CashQuantityReducer::new(ReducerConfig {
            identity: identity.clone(),
            initial_cash: qty * price,
            scales: ScaleSpec {
                money_scale: 2,
                price_scale: 2,
                quantity_scale: 0,
                money_increment: 1,
                price_increment: 1,
                quantity_increment: 1,
            },
        })
        .unwrap();
        let event = |time| EventEnvelope {
            event_id: format!("e{time}"),
            effective_time: time,
            sequence: 1,
            identity: identity.clone(),
        };
        book.apply(ReducerEvent::AcceptedOrder {
            envelope: event(1),
            order_id: "buy".into(),
            side: Side::Buy,
            requested_quantity: qty,
            cash_budget_limit_atoms: None,
            order_metadata: None,
        })
        .unwrap();
        book.apply(ReducerEvent::Fill {
            envelope: event(2),
            order_id: "buy".into(),
            fill_id: "fill".into(),
            quantity: qty,
            price,
            fee: 0,
        })
        .unwrap();
        book.apply(ReducerEvent::Mark {
            envelope: event(3),
            price: Some(price),
        })
        .unwrap();
        let before = book.snapshot();
        let action=serde_json::from_value(json!({"kind":"split","source_action_id":"action","source_row_id":"row",
            "split_numerator":num,"split_denominator":den,"eligible_quantity_atoms":qty.to_string(),"per_share_money_scale":2})).unwrap();
        book.apply(ReducerEvent::CorporateAction {
            envelope: event(4),
            action,
        })
        .unwrap();
        let after = book.snapshot();
        assert_eq!(after.position.quantity, qty * num / den);
        assert_eq!(after.position.gross_basis, before.position.gross_basis);
        assert_eq!(
            before.valuation, after.valuation,
            "case {case}, {num}:{den}"
        );
        let ValuationSnapshot::Available {
            market_value,
            equity,
            cash,
            ..
        } = after.valuation
        else {
            panic!("lost split mark")
        };
        assert_eq!(cash, 0);
        assert_eq!(market_value, after.position.quantity * (price / num * den));
        assert_eq!(market_value, qty * price);
        assert_eq!(equity as f64 / (qty * price) as f64 - 1., 0.);
    }
}

// Cholesky of M + epsilon I is a direct spectral bound: positive pivots imply
// lambda_min(M) > -epsilon. This also admits singular panels with identical legs.
fn assert_correlation(matrix: Vec<Vec<Option<f64>>>, n: usize, case: u64) {
    assert_eq!(matrix.len(), n);
    let mut l = vec![vec![0.; n]; n];
    for (i, row) in matrix.iter().enumerate() {
        assert_eq!(row.len(), n);
        assert_eq!(row[i], Some(1.));
        for (j, cell) in row.iter().enumerate().take(i + 1) {
            let x = cell.unwrap();
            let y = matrix[j][i].unwrap();
            assert!((-1.0..=1.).contains(&x) && (-1.0..=1.).contains(&y));
            assert!((x - y).abs() < 1e-14);
            let dot: f64 = l[i][..j].iter().zip(&l[j][..j]).map(|(a, b)| a * b).sum();
            l[i][j] = if i == j {
                let pivot = x + 1e-10 - dot;
                assert!(pivot > 0., "case {case}, pivot {i}: {pivot}");
                pivot.sqrt()
            } else {
                (x - dot) / l[j][j]
            };
        }
    }
}

#[test]
fn correlation_panels_are_positive_semidefinite() {
    let times: Vec<_> = (0..32).map(|i| i * 86_400_000_i64).collect();
    for case in 0..160 {
        let mut rng = Rng(0xc500_0000 + case);
        let weights = rng.weights();
        let n = weights.len();
        let mut sources: Vec<_> = weights
            .into_iter()
            .enumerate()
            .map(|(i, w)| {
                // Force both an underwater day and a recovery, then include rank ties.
                let mut nav = vec![100., 98., 101.];
                while nav.len() < times.len() {
                    nav.push(nav.last().unwrap() * (1. + (rng.index(11) as f64 - 5.) / 100.));
                }
                source(&format!("S{i}"), w, &times, &nav)
            })
            .collect();
        if case % 4 == 0 {
            sources[1].observations = sources[0].observations.clone();
        }
        let config = CompositionConfig {
            schema_version: CONTRACT.into(),
            mode: AllocationMode::InitialOnly,
            rebalance_schedule: None,
            rebalance_fee_bps: 0,
            risk_free_rate_annual: 0.,
            rolling_window: 5,
            rolling_pairs: vec![],
            valuation_mode: ValuationMode::UnconvertedReturnIndex,
        };
        let m = compose(
            CompositionInput { config, sources },
            &|| false,
            &|_, _, _| {},
        )
        .unwrap()
        .correlation_matrix
        .unwrap();
        assert_eq!(m.overlap_return_count, times.len() - 1);
        for matrix in [m.pearson, m.spearman, m.drawdown] {
            assert_correlation(matrix, n, case);
        }
    }
}

#[test]
fn trial_penalty_probabilities_and_null_safety() {
    for case in 0..112 {
        let mut rng = Rng(0xc600_0000 + case);
        let n = 8 + rng.index(90);
        let returns: Vec<_> = (0..n).map(|_| rng.uniform(-0.04, 0.045)).collect();
        let variance = rng.uniform(0.0001, 0.04);
        let mut previous = psr(&returns, 0.).unwrap();
        assert!((0.0..=1.).contains(&previous));
        for count in [2, 3, 5, 10, 20, 100, 1000, 10_000] {
            let score = dsr(&returns, count, variance).unwrap();
            assert!(
                (0.0..=previous).contains(&score),
                "case {case}, trials {count}"
            );
            previous = score;
        }
        let mut p: Vec<_> = (0..n).map(|_| rng.uniform(0., 1.)).collect();
        if case % 2 == 0 {
            p[..4].copy_from_slice(&[0., 0.01, 0.01, 1.]);
        }
        let q = fdr_bh(&p).unwrap();
        assert_eq!(q.len(), n);
        for (p, q) in p.into_iter().zip(q) {
            assert!((p..=1.).contains(&q), "case {case}, {p} -> {q}");
        }
        for bad in [
            vec![],
            vec![0.; n],
            vec![returns[0]; n],
            vec![0., 1., f64::NAN, 2.],
            vec![1., 2., 3., f64::INFINITY],
        ] {
            assert_eq!(psr(&bad, 0.), None);
            assert_eq!(dsr(&bad, 5, variance), None);
        }
        assert!(dsr(&returns, 1, variance).is_none());
        assert!(dsr(&returns, 2, 0.).is_none());
        assert!(fdr_bh(&[]).is_none());
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.1, 1.1] {
            assert!(fdr_bh(&[0., invalid, 1.]).is_none());
        }
    }
}
