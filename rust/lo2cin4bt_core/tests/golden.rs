//! Public state-machine goldens. End-to-end runner cases are colocated with
//! their private adapters under desktop_runner. Filter on gNN_ for each case.
//! Expected clock edges, balances and quotes are independent constants.

use lo2cin4bt_core::engine_runtime::capital_pool::listing::{DropRule, Group, Minute, MinutePool};
use lo2cin4bt_core::engine_runtime::first_breakout::{evaluate, Observation};
use lo2cin4bt_core::engine_runtime::fixed_expiry::{Action, Phase, Rule, Scheduler, Signal, Tick};
use lo2cin4bt_core::engine_runtime::yield_proxy::Point;
use lo2cin4bt_core::market_data_kernel::vintage::{
    DailyWindow, Ledger, Phase as VintagePhase, Publication, SessionClock, Vintage,
};
use lo2cin4bt_core::static_exchange_calendars::StaticCalendarId;

#[test]
fn g09_first_breakout_fixed_expiry() {
    let mut clock = Scheduler::new(Rule {
        research_delay_bars: 1,
        wait_bars: 2,
        hold_bars: 3,
        exit_phase: Phase::Open,
    })
    .unwrap();
    // With lookback 2 the high tie on bar 3 is not a breakout. Bar 5
    // extends the breakout and cannot restart the waiting or holding clock.
    let prices = [
        7., 10., 9., 10., 11., 12., 8., 8., 9., 8., 8., 8., 8., 8., 8., 8., 8.,
    ];
    let mut observed = vec![];
    let mut triggers = vec![];
    let mut actions = vec![];
    for (i, price) in prices.into_iter().enumerate() {
        let bar = i as u64;
        let open = i as i64 * 10;
        for phase in [Phase::Open, Phase::Close] {
            let at_ns = if phase == Phase::Open { open } else { open + 9 };
            let mut signal = None;
            if phase == Phase::Close {
                if let Some(hit) = evaluate(&observed, 2, at_ns).unwrap() {
                    if i == 4 {
                        assert_eq!(hit.previous_high, 10.);
                        assert!(!hit.above);
                    }
                    if hit.first {
                        triggers.push((bar - 1, bar));
                        signal = Some(Signal {
                            id: bar - 1,
                            observed_bar: bar - 1,
                            observed_ns: open - 1,
                            available_ns: open - 1,
                        });
                    }
                }
                observed.push(Observation {
                    bar,
                    observed_ns: at_ns,
                    available_ns: at_ns,
                    value: Some(price),
                });
            }
            if let Some(action) = clock
                .step(Tick {
                    bar,
                    phase,
                    at_ns,
                    signal,
                })
                .unwrap()
                .action
            {
                actions.push((bar, phase, action));
            }
        }
    }
    assert_eq!(triggers, [(4, 5), (8, 9)]);
    // The later edge arrives during the holding interval.
    assert_eq!(
        actions,
        [
            (8, Phase::Open, Action::Enter(4)),
            (11, Phase::Open, Action::Exit(4))
        ]
    );
}

#[test]
fn g10_minute_pool_staggered_listing() {
    use lo2cin4bt_core::engine_runtime::capital_pool::{listing::SleeveStep, Kind, Update};
    const MINUTE: i64 = 60_000;
    // A position crosses midnight UTC. Settlement has to wait for the
    // close, then include the unlisted group's untouched wallet.
    const START: i64 = -3 * MINUTE;
    let settle = |_: Phase, steps: &[SleeveStep], _: &[i64]| {
        Ok(match steps[0].action {
            Some(Action::Enter(_)) => vec![Update {
                sleeve: 0,
                kind: Kind::Enter,
                equity_delta: -1,
                initial_margin: 80,
            }],
            Some(Action::Exit(_)) => vec![Update {
                sleeve: 0,
                kind: Kind::Exit,
                equity_delta: 21,
                initial_margin: 0,
            }],
            None => vec![],
        })
    };
    let rule = DropRule {
        lag: 1,
        threshold: 0.03,
        hold_bars: 2,
    };
    let groups = [
        Group {
            first_open_ms: START,
            sleeves: vec![rule; 2],
        },
        Group {
            first_open_ms: START + 420 * MINUTE,
            sleeves: vec![rule],
        },
    ];
    let mut pool = MinutePool::new(1001, START, &groups).unwrap();
    let mut restored = pool.clone();
    for i in 0..425 {
        let open_ms = START + i * MINUTE;
        let close_ms = open_ms + MINUTE - 1;
        let bar = Minute {
            open_ms,
            close_ms,
            available_ns: close_ms * 1_000_000,
            close: if i == 0 { 100. } else { 96. },
        };
        let rows = [
            Some(bar),
            (i >= 420).then_some(Minute {
                close: if i > 420 { 96. } else { 100. },
                ..bar
            }),
        ];
        if matches!(i, 3 | 4 | 419 | 420 | 422 | 423) {
            restored =
                MinutePool::restore(&restored.checkpoint().unwrap(), 1001, START, &groups).unwrap();
        }
        if i == 421 {
            let before = pool.checkpoint().unwrap();
            assert_eq!(
                pool.step(open_ms, &[Some(bar), None], |_, _, _| Ok(vec![]))
                    .unwrap_err(),
                "missing listed minute"
            );
            assert_eq!(pool.checkpoint().unwrap(), before);
        }
        let edges = pool.step(open_ms, &rows, settle).unwrap();
        assert_eq!(edges, restored.step(open_ms, &rows, settle).unwrap());
        let expected = match i {
            0 | 1 => [251, 250, 500],
            2 => [250, 250, 500],
            3 => [271, 250, 500],
            _ => [256, 255, 510],
        };
        assert_eq!(pool.balances(), expected);
        if i == 4 {
            let transfer = edges[0].settlement.transfer.as_ref().unwrap();
            assert_eq!((transfer.due_ms, transfer.executed_ms), (0, MINUTE));
            assert_eq!(transfer.delta, [-15, 5, 10]);
        }
        for (phase, edge) in edges.iter().enumerate() {
            let nav = match (i, phase) {
                (0 | 1, _) => 1001,
                (2, _) | (3, 0) => 1000,
                _ => 1021,
            };
            assert_eq!(edge.prelisting_idle, if i < 420 { expected[2] } else { 0 });
            assert_eq!(edge.listed + edge.prelisting_idle, nav);
            assert_eq!(edge.steps.len(), if i < 420 { 2 } else { 3 });
        }
        if i == 422 {
            assert_eq!(edges[0].steps[2].action, Some(Action::Enter(1)));
        }
        if i == 423 {
            assert_eq!(edges[1].steps[2].action, Some(Action::Exit(1)));
        }
    }
    assert_eq!(pool.checkpoint().unwrap(), restored.checkpoint().unwrap());
}

#[test]
fn g11_yield_proxy_act360() {
    let mut ledger = Ledger::new("bill", 0).unwrap();
    let clock = SessionClock::new(
        StaticCalendarId::Xnys,
        "America/New_York",
        "2023-12-28",
        "2024-01-03",
        VintagePhase::Open,
        2,
    )
    .unwrap();
    let window = |ledger: &Ledger| {
        ledger
            .session_window(&clock, "2024-01-03", 2, 7 * 86_400_000_000_000)
            .unwrap()
    };
    assert_eq!(window(&ledger), DailyWindow::Warmup { available: 0 });
    for (id, time, rate) in [
        ("first", "2023-12-28T14:00:00Z", 3.6),
        ("second", "2023-12-29T14:00:00Z", 7.2),
        ("future", "2024-01-02T14:00:00Z", 99.),
    ] {
        ledger
            .insert(Vintage {
                series_id: "bill".into(),
                source_row_id: id.into(),
                observed_at: time.into(),
                first_seen_at: time.into(),
                publication: Publication::FirstSeen,
                value: rate,
            })
            .unwrap();
    }
    let DailyWindow::Ready(mut rows) = window(&ledger) else {
        panic!("rates missing")
    };
    assert_eq!(rows[0].sample_session, "2023-12-28");
    assert_eq!(rows[1].sample_session, "2023-12-29");
    let start = Point::start("2023-12-29".parse().unwrap(), 100.).unwrap();
    let holiday = start.advance(&rows[0]).unwrap();
    assert_eq!(holiday.days, 4);
    // 100 * (1 + 4 * .036 / 360), followed by a single day at 7.2%.
    assert!((holiday.close - 100.04).abs() < 1e-12);
    assert!((holiday.advance(&rows[1]).unwrap().close - 100.060008).abs() < 1e-12);
    rows[0].selection.value = -0.9;
    assert!((start.advance(&rows[0]).unwrap().close - 99.99).abs() < 1e-12);
    rows[0].selection.observed_ns = rows[0].decision_ns;
    rows[0].selection.eligible_ns = rows[0].decision_ns;
    assert!(start.advance(&rows[0]).is_err());
}
