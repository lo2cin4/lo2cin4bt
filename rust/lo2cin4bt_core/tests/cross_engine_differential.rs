//! Compare the same next-open strategy on the native cash and continuous paths.
#[expect(dead_code, reason = "Other tests use the split and replay fixtures")]
#[path = "common/historical_cutoff.rs"]
mod historical_cutoff;

use historical_cutoff::{config, day, execute_with, fill_records, marks, SCORE, START};
use lo2cin4bt_core::{
    run_accounting, run_daily_rank_accounting, run_timeline_accounting,
    static_exchange_calendars::{static_sessions_in_range, StaticCalendarId},
    yahoo_market_data_ingress::{
        YahooChartTransport, YahooChartWindow, YahooHttpError, YahooHttpResponse,
    },
    AccountingConfig, AccountingInput, CheckpointInput, TimelineAccountingConfig,
    TimelineAccountingInput, TimelineActionInput, TimelineCheckpointInput,
};
use serde_json::json;

// Prices are cents, quantities are microshares, money is in 1e-8 USD.
// Two held sessions have both overnight and intraday returns.
const OPEN: [i128; 7] = [9900, 10050, 9950, 9950, 9800, 10150, 10000];
const CLOSE: [i128; 7] = [10050, 9950, 9950, 9700, 9900, 10200, 10000];
const SIGNAL: i128 = 9950;
const SHARE: i128 = 1_000_000;
const USD: i128 = 100_000_000;
const STARTING: i128 = 19_900 * USD;

fn dollars(cents: i128) -> f64 {
    cents as f64 / 100.0
}

struct Market;

impl YahooChartTransport for Market {
    fn fetch_chart(
        &mut self,
        symbol: &str,
        window: &YahooChartWindow,
        interval: &str,
    ) -> Result<YahooHttpResponse, YahooHttpError> {
        assert_eq!((symbol, interval), ("SPY", "1d"));
        assert_eq!(window.start.date_naive(), day(START));
        let times: Vec<_> =
            static_sessions_in_range(StaticCalendarId::Xnys, day(START), day(SCORE))
                .unwrap()
                .iter()
                .map(|s| s.open_utc.timestamp())
                .collect();
        let body = json!({"chart":{"error":null,"result":[{
            "meta":{"symbol":symbol,"currency":"USD","exchangeTimezoneName":"America/New_York"},
            "timestamp":times,"events":{"splits":{},"dividends":{}},
            "indicators":{"quote":[{"open":OPEN.map(dollars),"high":vec![110;times.len()],
                "low":vec![95;times.len()],"close":CLOSE.map(dollars),"volume":vec![1_000_000;times.len()]}],
                "adjclose":[{"adjclose":CLOSE.map(dollars)}]}
        }]}}).to_string();
        Ok(YahooHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })
    }
}

fn near(actual: f64, expected: f64, date: &str) {
    assert!(
        (actual - expected).abs() < 1e-9,
        "{date}: {actual} != {expected}"
    );
}

fn compare(bps: i128) {
    let sessions =
        static_sessions_in_range(StaticCalendarId::Xnys, day(START), day(SCORE)).unwrap();
    let dates: Vec<_> = sessions.iter().map(|s| s.session_label.clone()).collect();
    assert_eq!(dates.len(), CLOSE.len());
    let starting_equity = (STARTING / USD) as f64;
    let cost_rate = bps as f64 / 10_000.0;
    let fee = STARTING * bps / 10_000;
    let entry = json!({"field":"close","op":"le","value":dollars(SIGNAL)});

    // Weight engines charge on pre-trade NAV. With 50 bps, the $99.50 fee
    // leaves exactly 199 shares at $99.50, worth $19,900 at exit. Thus one
    // fixed cash fee matches both charges without rounding or idle cash.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut strategy = config("SPY", START);
    strategy["simulation"]["account"]["starting_balance"] = json!(starting_equity);
    strategy["simulation"]["cash_quantity_capability"]["fee_model"]["fixed_fee_atoms"] =
        json!(fee.to_string());
    strategy["computed_fields"] = json!([]);
    strategy["signals"] = json!({"entry":entry,
        "exit":{"field":"close","op":"gt","value":dollars(SIGNAL)}});
    execute_with(root, "parity", &strategy, || Market, false).unwrap();
    let nav = marks(root, "parity");
    let fills = fill_records(root, "parity");
    assert_eq!(nav.len(), dates.len());
    assert_eq!(fills.len(), 2);

    let cfg = AccountingConfig {
        starting_equity,
        cost_rate,
        ..Default::default()
    };
    let rank = run_daily_rank_accounting(
        serde_json::from_value(json!({
            "config":cfg,"dates":dates,"symbols":["SPY"],"open":OPEN.map(dollars),
            "close":CLOSE.map(dollars),"execute_next_open":true,"eligible_rule":entry,
            "rank_by":"close","top_n":1
        }))
        .unwrap(),
    )
    .unwrap();

    let mut checkpoints = Vec::new();
    let mut timeline = Vec::new();
    for (i, date) in dates.iter().enumerate() {
        let prior = CLOSE[i.saturating_sub(1)] as f64;
        let held = i > 0 && CLOSE[i - 1] <= SIGNAL;
        let target_weights =
            std::collections::BTreeMap::from([("SPY".to_string(), f64::from(held))]);
        // Entry and exit opens equal their closes, so the close-only adapter
        // sees the same trade prices. Other sessions include intraday P&L.
        checkpoints.push(CheckpointInput {
            time: date.clone(),
            returns: [("SPY".into(), CLOSE[i] as f64 / prior - 1.0)].into(),
            target_weights: target_weights.clone(),
            ..Default::default()
        });
        for (phase, change, actions) in [
            (
                "open",
                OPEN[i] as f64 / prior - 1.0,
                vec![TimelineActionInput {
                    action: "set_target_weights".into(),
                    target_weights,
                    reason: None,
                }],
            ),
            ("close", CLOSE[i] as f64 / OPEN[i] as f64 - 1.0, vec![]),
        ] {
            timeline.push(TimelineCheckpointInput {
                date: date.clone(),
                phase: phase.into(),
                returns: [("SPY".into(), change)].into(),
                actions,
            });
        }
    }
    let account = run_accounting(AccountingInput {
        config: cfg,
        checkpoints,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .unwrap();
    let clock = run_timeline_accounting(TimelineAccountingInput {
        config: TimelineAccountingConfig {
            starting_equity,
            cost_rate,
            ..Default::default()
        },
        checkpoints: timeline,
    })
    .unwrap();
    assert_eq!(account.events.len(), dates.len());
    assert_eq!(clock.daily_events.len(), dates.len());
    assert_eq!(clock.events.len(), 2 * dates.len());
    assert_eq!(rank.events.len(), dates.len());

    let mut cash = STARTING;
    let mut quantity = 0;
    let mut previous = STARTING;
    let mut prior_equities = [starting_equity; 3];
    let mut trades = fills.iter();
    for (i, date) in dates.iter().enumerate() {
        let held = (2..6).contains(&i);
        let changed = held != (quantity > 0);
        let cost = if changed { fee } else { 0 };
        if changed {
            assert_eq!(OPEN[i], CLOSE[i]);
            assert_eq!(cost * 10_000, (cash + quantity * OPEN[i]) * bps);
            let delta = if held {
                (cash - cost) / OPEN[i]
            } else {
                -quantity
            };
            assert_eq!(delta % SHARE, 0);
            cash -= delta * OPEN[i] + cost;
            quantity += delta;
            let fill = trades.next().unwrap();
            assert_eq!(
                fill["event_time_ns"],
                sessions[i]
                    .open_utc
                    .timestamp_nanos_opt()
                    .unwrap()
                    .to_string()
            );
            assert_eq!(fill["side"], if held { "Buy" } else { "Sell" });
            assert_eq!(fill["quantity_atoms"], delta.abs().to_string());
            assert_eq!(fill["price_atoms"], OPEN[i].to_string());
            assert_eq!(fill["fee_atoms"], cost.to_string());
            assert_eq!(fill["cash_atoms"], cash.to_string());
            assert_eq!(fill["position_quantity_atoms"], quantity.to_string());
        }
        let market = quantity * CLOSE[i];
        let value = cash + market;
        assert_eq!(nav[i], [quantity, CLOSE[i], market, cash, value], "{date}");
        let a = &account.events[i];
        let t = &clock.daily_events[i];
        let r = &rank.events[i];
        assert_eq!((&a.time, &t.date, &r.date), (date, date, date));
        let open = &clock.events[2 * i];
        let close = &clock.events[2 * i + 1];
        near(open.turnover, f64::from(changed), date);
        near(close.turnover, 0.0, date);
        near(open.gross_exposure, f64::from(held), date);
        assert_eq!(r.decision_row, i.saturating_sub(1));
        let engines = [
            (
                a.equity_after_trade,
                a.portfolio_return,
                a.gross_exposure,
                a.turnover,
                a.equity_before_trade - a.equity_after_trade,
            ),
            (
                t.equity_after_trade,
                t.portfolio_return,
                t.gross_exposure,
                t.turnover,
                t.trade_cost,
            ),
            (
                r.equity_after_trade,
                r.portfolio_return,
                r.executed_weights[0],
                r.turnover,
                r.trade_cost,
            ),
        ];
        // portfolio_return is gross. Compare net returns separately from
        // each engine's own consecutive session-close equity observations.
        for (prior, (equity, ret, weight, turnover, paid)) in prior_equities.iter_mut().zip(engines)
        {
            near(equity, value as f64 / USD as f64, date);
            near(ret, (value + cost) as f64 / previous as f64 - 1.0, date);
            near(
                equity / *prior - 1.0,
                value as f64 / previous as f64 - 1.0,
                date,
            );
            near(weight, f64::from(held), date);
            near(turnover, f64::from(changed), date);
            near(paid, cost as f64 / USD as f64, date);
            *prior = equity;
        }
        previous = value;
    }
    assert!(trades.next().is_none());
    for ret in [account.total_return, clock.total_return, rank.total_return] {
        near(ret, previous as f64 / STARTING as f64 - 1.0, SCORE);
    }
}

#[test]
fn zero_friction_next_open_parity() {
    compare(0);
}

#[test]
fn matched_fees_next_open_parity() {
    compare(50);
}

#[test]
fn daily_loss_gate_matches_close_to_close_accounting() {
    // 100 -> 110 -> 99 crosses a 50 bp loss gate. Summing the two legs
    // would incorrectly keep the position open at a reported 0% return.
    let first = "2026-12-03";
    let next = "2026-12-04";
    let target = || [("SPY".to_owned(), 1.)].into();
    let account = run_accounting(AccountingInput {
        config: AccountingConfig {
            risk_gates: lo2cin4bt_core::AccountingRiskGateConfig {
                max_daily_loss: Some(0.005),
                gate_action: Some("flatten".into()),
                ..Default::default()
            },
            ..Default::default()
        },
        checkpoints: [(first, 0.), (next, -0.01)]
            .map(|(date, ret)| CheckpointInput {
                time: date.into(),
                returns: [("SPY".into(), ret)].into(),
                target_weights: target(),
                ..Default::default()
            })
            .into(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .unwrap();
    let timeline = run_timeline_accounting(TimelineAccountingInput {
        config: TimelineAccountingConfig {
            risk_gates: lo2cin4bt_core::timeline::TimelineRiskGateConfig {
                max_daily_loss: Some(0.005),
                gate_action: Some("flatten".into()),
                ..Default::default()
            },
            ..Default::default()
        },
        checkpoints: [
            (first, "close", 0.),
            (next, "open", 0.10),
            (next, "close", -0.10),
        ]
        .map(|(date, phase, ret)| TimelineCheckpointInput {
            date: date.into(),
            phase: phase.into(),
            returns: [("SPY".into(), ret)].into(),
            actions: vec![TimelineActionInput {
                action: "set_target_weights".into(),
                target_weights: target(),
                reason: None,
            }],
        })
        .into(),
    })
    .unwrap();
    assert_eq!(account.risk_gate_events.len(), 1);
    assert_eq!(timeline.risk_gate_events.len(), 1);
    let gate = &timeline.risk_gate_events[0];
    assert_eq!(gate.phase, "close");
    assert_eq!(gate.gate, "max_daily_loss");
    near(gate.observed, -0.01, next);
    near(gate.observed, account.risk_gate_events[0].observed, next);
    assert_eq!(timeline.daily_events[1].gross_exposure, 0.);
    assert_eq!(account.events[1].gross_exposure, 0.);
    near(timeline.final_equity, account.final_equity, next);
}
