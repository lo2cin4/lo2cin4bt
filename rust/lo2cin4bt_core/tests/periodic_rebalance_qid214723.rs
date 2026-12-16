//! WO-2: exchange-close NAVs and a matched zero-interest control.
use lo2cin4bt_core::composition::{
    periodic::*, NavObservation, SamplingPeriod, SourceIdentity, StrategySource,
};
use lo2cin4bt_core::static_exchange_calendars::{static_sessions_in_range, StaticCalendarId};
use sha2::{Digest, Sha256};

const RATE: f64 = 0.0005;

fn near(actual: f64, expected: f64) {
    approx::assert_abs_diff_eq!(actual, expected, epsilon = 1e-10);
}

fn key(symbol: &str) -> SourceKey {
    SourceKey {
        run_id: format!("run_{symbol}"),
        candidate_id: format!("{symbol}:single_backtest:fixed"),
    }
}

fn config(start: &str, end: &str, schedule: SessionSchedule) -> PeriodicConfig {
    PeriodicConfig {
        calendar_id: StaticCalendarId::Xnys,
        start_date: start.into(),
        end_date: end.into(),
        schedule,
        initial_capital: 10_000.0,
        rebalance_fee_bps: 5.0,
        risk_free_rate_annual: 0.0,
        cash_replacements: vec![key("ALPHA")],
    }
}

// Complete daily native observations. The synthetic prices change only on the
// specified dates. Even a flat session has its own exact close timestamp.
fn source(cfg: &PeriodicConfig, symbol: &str, bps: u32, changes: &[(&str, f64)]) -> StrategySource {
    let id = key(symbol);
    let sessions = static_sessions_in_range(
        cfg.calendar_id,
        cfg.start_date.parse().unwrap(),
        cfg.end_date.parse().unwrap(),
    )
    .unwrap();
    let mut nav = 100.0;
    let mut changes = changes.iter().copied().peekable();
    let observations = sessions
        .into_iter()
        .map(|s| {
            if let Some((_, value)) = changes.next_if(|(date, _)| *date == s.session_label) {
                nav = value;
            }
            let time_ms = s.close_utc.timestamp_millis();
            NavObservation {
                time_ms,
                valid_until_ms: time_ms,
                nav,
                long_exposure: None,
                short_exposure: None,
                cash_weight: None,
                receivable_weight: None,
                position_value_weight: None,
                valuation_basis: Default::default(),
                asset_weights: None,
            }
        })
        .collect();
    assert!(changes.next().is_none(), "fixture date is not a session");
    StrategySource {
        identity: SourceIdentity {
            run_id: id.run_id,
            candidate_id: id.candidate_id,
            result_hash: format!("{:x}", Sha256::digest(symbol)),
            parameter_hash: "b".repeat(64),
            data_version: "synthetic".into(),
        },
        weight_bps: bps,
        period: SamplingPeriod::Fixed { seconds: 86_400 },
        valuation_currency: "USD".into(),
        cash_flow_adjusted: true,
        observations,
        closed_asset_trades: None,
        attribution: None,
    }
}

fn run(cfg: &PeriodicConfig, sources: &[StrategySource]) -> ComparisonReceipt {
    let receipt = compare("wo2", cfg, sources, &|| false).unwrap();
    let report = &receipt.report;
    let digest = Sha256::digest(serde_json::to_vec(report).unwrap());
    assert_eq!(receipt.receipt_sha256, format!("{digest:x}"));
    assert_eq!(report.run_id, "wo2");
    assert_eq!(report.engine_version, env!("CARGO_PKG_VERSION"));
    assert_eq!(report.config_sha256.len(), 64);
    assert_eq!(report.inputs.len(), sources.len());
    for (input, source) in report.inputs.iter().zip(sources) {
        assert_eq!(input.identity, source.identity);
        assert_eq!(input.weight_bps, source.weight_bps);
        assert_eq!(input.dataset_sha256.len(), 64);
    }
    for session in &report.sessions {
        let strategy = &session.strategy;
        let control = &session.cash_control;
        near(session.nav_diff, strategy.nav - control.nav);
        near(
            session.return_diff,
            strategy.period_return - control.period_return,
        );
        near(
            session.cumulative_fee_diff,
            strategy.cumulative_fee - control.cumulative_fee,
        );
        for (row, is_control) in [(strategy, false), (control, true)] {
            assert_eq!(row.sleeves.len(), sources.len());
            let gross: f64 = row.sleeves.iter().map(|s| s.before_value).sum();
            let mut turnover = 0.0;
            let mut fees = 0.0;
            for (s, source) in row.sleeves.iter().zip(sources) {
                let cash = is_control
                    && cfg.cash_replacements.iter().any(|k| {
                        k.run_id == source.identity.run_id
                            && k.candidate_id == source.identity.candidate_id
                    });
                assert_eq!(s.fee_exempt, cash);
                near(s.before_weight, s.before_value / gross);
                near(s.after_weight, s.after_value / row.nav);
                if session.rebalance {
                    near(s.after_weight, f64::from(source.weight_bps) / 10_000.0);
                } else {
                    assert_eq!(s.before_value, s.after_value);
                }
                let trade = s.after_value - s.before_value;
                near(s.buy, trade.max(0.0));
                near(s.sell, (-trade).max(0.0));
                let fee = if cash { 0.0 } else { RATE * trade.abs() };
                near(s.fee, fee);
                turnover += trade.abs();
                fees += fee;
            }
            near(row.turnover, turnover);
            near(row.fee, fees);
            near(row.nav + fees, gross);
        }
    }
    receipt
}

#[test]
fn quarterly_drift_security_fees_and_matched_cash_nav() {
    let cfg = config("2025-12-30", "2026-12-11", SessionSchedule::Quarterly);
    let sources = [
        source(
            &cfg,
            "ALPHA",
            5000,
            &[
                ("2025-12-31", 110.),
                ("2026-01-02", 120.),
                ("2026-03-31", 90.),
            ],
        ),
        source(
            &cfg,
            "SPY",
            5000,
            &[
                ("2025-12-31", 95.),
                ("2026-01-02", 90.),
                ("2026-04-01", 112.5),
            ],
        ),
    ];
    let receipt = run(&cfg, &sources);
    let report = &receipt.report;
    let rows = &report.sessions;
    assert_eq!(rows.len(), 240);
    let dates: Vec<_> = rows
        .iter()
        .filter(|s| s.rebalance)
        .map(|s| s.date.as_str())
        .collect();
    assert_eq!(
        dates,
        ["2026-01-02", "2026-04-01", "2026-07-01", "2026-10-01"]
    );
    near(rows[1].strategy.sleeves[0].after_weight, 5500.0 / 10250.0);
    near(rows[2].strategy.sleeves[0].sell, 750.375);
    near(rows[2].strategy.sleeves[1].buy, 749.625);
    // At equal weights the two security trades total the pre-trade spread.
    // In the control only SPY pays: it buys in January and sells in April.
    let jan = 10500.0 - RATE * 1500.0;
    let cash_jan = (9500.0 + RATE * 4500.0) / (1.0 + RATE / 2.0);
    let apr = jan * (1.0 - RATE / 4.0);
    let cash_apr = cash_jan * (1.125 - RATE * 0.625) / (1.0 - RATE / 2.0);
    for row in rows {
        let (strategy, control) = match row.date.as_str() {
            "2025-12-30" => (10000., 10000.),
            "2025-12-31" => (10250., 9750.),
            "2026-03-31" => (jan * 0.875, cash_jan),
            d if d < "2026-04-01" => (jan, cash_jan),
            _ => (apr, cash_apr),
        };
        near(row.strategy.nav, strategy);
        near(row.cash_control.nav, control);
    }
    let end = rows.last().unwrap();
    assert_eq!(end.date, "2026-12-11");
    assert_eq!(end.time_ms, 1_797_022_800_000);
    assert_eq!(report.periods.len(), 5);
    let first = &report.periods[0];
    assert_eq!(first.start_date, "2025-12-30");
    assert_eq!(first.end_date, "2026-01-02");
    near(first.difference.total_return, (jan - cash_jan) / 10000.0);
    near(first.difference.fees, 0.75 - (9500.0 - cash_jan));
    let summary = &report.summary;
    near(summary.strategy.fees, 2.06240625);
    near(summary.cash_control.fees, 0.42191408887);
    near(summary.difference.fees, end.cumulative_fee_diff);
    near(summary.difference.total_return, (apr - cash_apr) / 10000.0);
    near(summary.difference.cagr.unwrap(), -0.020003718653822222);
    near(summary.difference.sharpe.unwrap(), -0.229991250388367);
    near(summary.difference.max_drawdown, -0.07498750312421887);
    println!(
        "WO-2 quarterly strategy NAV {} fees {}, control NAV {} fees {}, SHA-256 {}",
        end.strategy.nav,
        end.strategy.cumulative_fee,
        end.cash_control.nav,
        end.cash_control.cumulative_fee,
        receipt.receipt_sha256
    );
}

#[test]
fn yearly_defers_both_new_year_holidays_to_first_close() {
    let cfg = config("2023-12-29", "2025-01-03", SessionSchedule::Yearly);
    let sources = [
        source(&cfg, "ALPHA", 4000, &[("2024-01-02", 120.)]),
        source(
            &cfg,
            "SPY",
            6000,
            &[("2024-01-02", 90.), ("2024-12-31", 112.5)],
        ),
    ];
    let report = run(&cfg, &sources).report;
    let events: Vec<_> = report.sessions.iter().filter(|s| s.rebalance).collect();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].date, "2024-01-02");
    assert_eq!(events[1].date, "2025-01-02");
    // Solve with the known direction of each trade, including the change
    // in the 60% target caused by the fee itself.
    let first = (10200. + 600. * RATE) / (1. + 0.2 * RATE);
    let control = (9400. + 5400. * RATE) / (1. + 0.6 * RATE);
    near(events[0].strategy.nav, first);
    near(events[0].cash_control.nav, control);
    near(events[1].strategy.sleeves[1].before_value, first * 0.75);
    near(
        events[1].cash_control.sleeves[0].before_value,
        control * 0.4,
    );
    let last = report.sessions.last().unwrap();
    near(
        last.strategy.nav,
        first * (1.15 - RATE * 0.35) / (1. - RATE * 0.2),
    );
    near(
        last.cash_control.nav,
        control * (1.15 - RATE * 0.75) / (1. - RATE * 0.6),
    );
}

fn explicit(dates: &[&str]) -> SessionSchedule {
    SessionSchedule::Explicit {
        dates: dates.iter().map(|d| (*d).into()).collect(),
    }
}

#[test]
fn explicit_early_close_zero_turnover_and_terminal_rebalance() {
    let mut cfg = config(
        "2026-11-25",
        "2026-11-30",
        explicit(&["2026-11-27", "2026-11-30"]),
    );
    cfg.cash_replacements.push(key("BETA"));
    let sources = [
        source(&cfg, "ALPHA", 2000, &[("2026-11-30", 80.)]),
        source(&cfg, "BETA", 3000, &[("2026-11-30", 90.)]),
        source(&cfg, "SPY", 5000, &[("2026-11-30", 110.)]),
    ];
    let rows = run(&cfg, &sources).report.sessions;
    assert_eq!(rows.len(), 3);
    assert!(rows[1].rebalance && rows[2].rebalance);
    assert_eq!(rows[1].time_ms, 1_795_802_400_000);
    for row in [&rows[1].strategy, &rows[1].cash_control] {
        assert_eq!(row.turnover, 0.);
        assert_eq!(row.fee, 0.);
        for sleeve in &row.sleeves {
            assert_eq!(sleeve.before_value, sleeve.after_value);
            assert_eq!(sleeve.buy + sleeve.sell + sleeve.fee, 0.);
        }
    }
    let legs = &rows[2].cash_control.sleeves;
    for s in &legs[..2] {
        assert!(s.buy > 0.);
        assert_eq!(s.fee, 0.);
    }
    assert!(legs[2].sell > 0. && legs[2].fee > 0.);
}

fn flat_pair() -> (PeriodicConfig, [StrategySource; 2]) {
    let cfg = config("2026-11-24", "2026-11-30", explicit(&["2026-11-27"]));
    let sources = [
        source(&cfg, "ALPHA", 5000, &[]),
        source(&cfg, "SPY", 5000, &[]),
    ];
    (cfg, sources)
}

fn rejection(cfg: &PeriodicConfig, sources: &[StrategySource]) -> String {
    match compare("wo2", cfg, sources, &|| false) {
        Ok(_) => panic!("unexpected success"),
        Err(error) => error.to_string(),
    }
}

#[test]
fn unresolvable_or_duplicate_strategy_leg_fails_closed() {
    let (mut cfg, sources) = flat_pair();
    cfg.cash_replacements = vec![key("MISSING")];
    let diagnostic = rejection(&cfg, &sources);
    assert!(diagnostic.contains("MISSING"), "{diagnostic}");
    cfg.cash_replacements = vec![key("ALPHA"), key("ALPHA")];
    rejection(&cfg, &sources);
    cfg.cash_replacements.pop();
    rejection(&cfg, &sources[1..]);
}

#[test]
fn missing_shifted_and_non_overlapping_closes_report_the_exact_leg_and_date() {
    let (cfg, sources) = flat_pair();
    for (damage, date) in [
        ("missing", "2026-11-27"),
        ("late", "2026-11-27"),
        ("disjoint", "2026-11-24"),
        ("final", "2026-11-30"),
    ] {
        let mut pair = sources.clone();
        let obs = &mut pair[1].observations;
        match damage {
            "missing" => {
                // Even a claimed as-of validity through Monday cannot replace Friday.
                obs[1].valid_until_ms = obs[3].time_ms;
                obs.remove(2);
            }
            "late" => {
                obs[2].time_ms += 1;
                obs[2].valid_until_ms += 1;
            }
            "disjoint" => {
                let other = config("2026-12-01", "2026-12-03", SessionSchedule::Yearly);
                *obs = source(&other, "SPY", 5000, &[]).observations;
            }
            _ => {
                obs.pop();
            }
        }
        let diagnostic = rejection(&cfg, &pair);
        assert!(
            diagnostic.contains("SPY") && diagnostic.contains(date),
            "{damage}: {diagnostic}"
        );
    }
    let short = config("2026-11-24", "2026-11-25", SessionSchedule::Quarterly);
    let mut pair = sources;
    pair[1].observations.truncate(1);
    let diagnostic = rejection(&short, &pair);
    assert!(
        diagnostic.contains("SPY") && diagnostic.contains("2026-11-25"),
        "{diagnostic}"
    );
}

#[test]
fn invalid_weights_cost_and_calendar_are_rejected() {
    let (cfg, mut sources) = flat_pair();
    let mut negative = serde_json::to_value(&sources[0]).unwrap();
    negative["weight_bps"] = (-1).into();
    assert!(serde_json::from_value::<StrategySource>(negative).is_err());
    for weight in [4999, 5001, 0] {
        sources[0].weight_bps = weight;
        rejection(&cfg, &sources);
    }
    sources[0].weight_bps = 5000;
    for fee in [-1., 10_000., f64::NAN, f64::INFINITY] {
        let mut invalid = cfg.clone();
        invalid.rebalance_fee_bps = fee;
        rejection(&invalid, &sources);
    }
    let mut unknown = serde_json::to_value(&cfg).unwrap();
    unknown["calendar_id"] = "NO_SUCH_CALENDAR".into();
    assert!(serde_json::from_value::<PeriodicConfig>(unknown).is_err());
    for dates in [
        &[][..],
        &["2026-11-26"],
        &["2026-11-24"],
        &["2026-12-01"],
        &["2026-11-31"],
        &["2026-11-27", "2026-11-27"],
        &["2026-11-27", "2026-11-25"],
    ] {
        let mut invalid = cfg.clone();
        invalid.schedule = explicit(dates);
        rejection(&invalid, &sources);
    }
}

#[test]
fn receipt_binds_config_and_native_data_even_when_nav_does_not_change() {
    let (mut cfg, mut sources) = flat_pair();
    let base = run(&cfg, &sources);
    assert_eq!(base.receipt_sha256, run(&cfg, &sources).receipt_sha256);
    assert!(base.report.summary.difference.sharpe.is_none());
    cfg.risk_free_rate_annual = 0.01;
    let changed = run(&cfg, &sources);
    assert_ne!(base.report.config_sha256, changed.report.config_sha256);
    assert_ne!(base.receipt_sha256, changed.receipt_sha256);
    for obs in &mut sources[0].observations {
        obs.nav *= 2.0;
    }
    let scaled = run(&cfg, &sources);
    assert_ne!(
        changed.report.inputs[0].dataset_sha256,
        scaled.report.inputs[0].dataset_sha256
    );
    assert_ne!(changed.receipt_sha256, scaled.receipt_sha256);
}
