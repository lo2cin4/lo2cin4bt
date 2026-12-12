//! Diagnostic for unquoted daily quote CSVs. No result is an authoring CONFIG.
//! Inputs: directory, first history date, first score date, last date,
//! lookback, principal, fee, quote decoding, new directory, symbols...
use lo2cin4bt_core::{
    engine_runtime::inverse_volatility::{allocate, compensated_weight_sum, Close, Column},
    metrics::{run_metrics_batch, MetricsBatchInput},
    static_exchange_calendars::{
        static_sessions_in_range, verify_embedded_calendar_checksums, StaticCalendarId,
    },
    timeline::{
        run_timeline_accounting, TimelineAccountingConfig, TimelineAccountingInput,
        TimelineActionInput, TimelineCheckpointInput,
    },
};
use serde_json::json;
use std::{collections::BTreeMap, fs, io::Write, path::Path};
type Quotes = BTreeMap<String, (f64, f64)>;

fn price(s: &str, mode: &str) -> f64 {
    let v = match mode {
        "nearest" => s.parse().unwrap(),
        "decimal_accumulator_v1" => {
            let (whole, fraction) = s.split_once('.').unwrap_or((s, ""));
            assert!(!whole.is_empty() && fraction.len() <= 18);
            let mut v = 0.;
            for digit in whole.bytes().chain(fraction.bytes()) {
                assert!(digit.is_ascii_digit());
                v = v * 10. + f64::from(digit - b'0');
            }
            v / (10_u64.pow(fraction.len() as u32) as f64)
        }
        _ => panic!("unsupported audit mode"),
    };
    assert!(v > 0. && v.is_finite());
    v
}

fn load(path: &Path, mode: &str) -> Quotes {
    let csv = fs::read_to_string(path).unwrap();
    let mut rows = csv.lines().filter(|l| !l.trim().is_empty());
    let fields: Vec<_> = rows.next().unwrap().split(',').collect();
    let [date, open, close, adj] = ["Date", "Open", "Close", "Adj Close"]
        .map(|name| fields.iter().position(|s| *s == name).unwrap());
    let mut quotes = BTreeMap::new();
    for line in rows {
        let cells: Vec<_> = line.split(',').collect();
        assert_eq!(fields.len(), cells.len());
        let a = price(cells[adj], mode);
        let o = price(cells[open], mode) * a / price(cells[close], mode);
        assert!(o.is_finite() && o > 0.);
        assert!(quotes.insert(cells[date].to_owned(), (o, a)).is_none());
    }
    quotes
}
pub fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [raw, history, start, end, window, initial, fee, mode, out, symbols @ ..] = args.as_slice()
    else {
        panic!("missing arguments")
    };
    assert!(!symbols.is_empty() && history < start && start <= end);
    let principal: f64 = initial.parse().unwrap();
    let cost: f64 = fee.parse().unwrap();
    let n: usize = window.parse().unwrap();
    assert!(n >= 2 && principal > 0. && principal.is_finite() && (0.0..1.0).contains(&cost));
    verify_embedded_calendar_checksums().unwrap();
    let dates = static_sessions_in_range(
        StaticCalendarId::Xnys,
        history.parse().unwrap(),
        end.parse().unwrap(),
    )
    .unwrap();
    let first = dates
        .iter()
        .position(|s| s.session_label == *start)
        .unwrap();
    assert_eq!(dates.last().unwrap().session_label, *end);
    assert!(first > n);
    let mut market = BTreeMap::new();
    for symbol in symbols {
        assert!(
            !symbol.is_empty()
                && symbol
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-')
        );
        let quotes = load(&Path::new(raw).join(format!("{symbol}.csv")), mode);
        let series = dates
            .iter()
            .map(|s| quotes[&s.session_label])
            .collect::<Vec<_>>();
        assert!(market.insert(symbol.clone(), series).is_none());
    }
    let out = Path::new(out);
    fs::create_dir(out).unwrap();
    let mut signals = vec![];
    let mut years = BTreeMap::<_, Vec<TimelineCheckpointInput>>::new();
    for i in first..dates.len() {
        let date = &dates[i].session_label;
        let prior = &dates[i - 1].session_label;
        let group = years.entry(&date[..4]).or_default();
        let change = prior[..7] != date[..7];
        if change || i == first {
            let mut actions = vec![];
            if change {
                let range = i - n - 1..i;
                let grid: Vec<_> = dates[range.clone()]
                    .iter()
                    .map(|d| d.close_utc.timestamp_nanos_opt().unwrap())
                    .collect();
                let series: Vec<_> = market
                    .iter()
                    .map(|(sym, q)| {
                        let bars = q[range.clone()]
                            .iter()
                            .zip(&grid)
                            .map(|(v, &t)| Close {
                                observed_ns: t,
                                available_ns: t,
                                price: v.1,
                            })
                            .collect::<Vec<_>>();
                        (sym, bars)
                    })
                    .collect();
                let cols: Vec<_> = series
                    .iter()
                    .map(|(s, b)| Column {
                        symbol: s,
                        adjusted_closes: b,
                    })
                    .collect();
                let scored = allocate(&cols, &grid, n, grid[n]).unwrap();
                let target_weights: BTreeMap<_, _> =
                    scored.iter().map(|(s, a)| (s.clone(), a.weight)).collect();
                let volatility: BTreeMap<_, _> = scored.iter().map(|(s, a)| (s, a.std)).collect();
                signals.push(json!({"signal":prior,"execution":date,"weights":target_weights,"volatility":volatility}));
                actions.push(TimelineActionInput {
                    action: "set_target_weights".into(),
                    target_weights,
                    reason: None,
                });
            }
            let returns = market
                .iter()
                .map(|(s, q)| {
                    (
                        s.clone(),
                        if i == first {
                            0.
                        } else {
                            q[i].0 / q[i - 1].1 - 1.
                        },
                    )
                })
                .collect();
            group.push(TimelineCheckpointInput {
                date: date.clone(),
                phase: "open".into(),
                returns,
                actions,
            });
        }
        let returns = market
            .iter()
            .map(|(s, q)| {
                (
                    s.clone(),
                    q[i].1
                        / (if change || i == first {
                            q[i].0
                        } else {
                            q[i - 1].1
                        })
                        - 1.,
                )
            })
            .collect();
        group.push(TimelineCheckpointInput {
            date: date.clone(),
            phase: "close".into(),
            returns,
            actions: vec![],
        });
    }
    // Only for reproducing a historically partitioned report. Exclude the
    // carry-in record from every table and verify continuity before proceeding.
    let mut equity = vec![principal];
    let mut labels = vec![dates[first - 1].session_label.clone()];
    let mut carried = BTreeMap::<String, f64>::new();
    let mut yearly = BTreeMap::new();
    let mut fills = vec![];
    let mut daily = vec![];
    for (year, mut checkpoints) in years {
        let seed = labels.len() > 1;
        let prior = labels.last().unwrap().clone();
        let last = *equity.last().unwrap();
        if seed {
            checkpoints.insert(
                0,
                TimelineCheckpointInput {
                    date: prior.clone(),
                    phase: "close".into(),
                    returns: market.keys().map(|s| (s.clone(), 0.)).collect(),
                    actions: vec![TimelineActionInput {
                        action: "set_target_weights".into(),
                        target_weights: carried.clone(),
                        reason: None,
                    }],
                },
            );
        }
        let config = TimelineAccountingConfig {
            starting_equity: last / (1. - cost * compensated_weight_sum(carried.values().copied())),
            cost_rate: cost,
            metric_time_unit: 252,
            metric_risk_free_rate: 0.,
            ..Default::default()
        };
        let answer = run_timeline_accounting(TimelineAccountingInput {
            config,
            checkpoints,
        })
        .unwrap();
        assert_eq!(
            serde_json::to_value(&answer.result_validation).unwrap()["status"],
            "valid"
        );
        yearly.insert(year,json!({"asset_ledger_summary":answer.result_tables.asset_ledger_summary,"result_validation":answer.result_validation}));
        if seed {
            assert!((answer.daily_events[0].equity_after_trade - last).abs() < 1e-8);
        }
        for row in answer.daily_events.into_iter().skip(usize::from(seed)) {
            assert_eq!(row.date, dates[first + daily.len()].session_label);
            equity.push(row.equity_after_trade);
            labels.push(row.date.clone());
            carried = row.target_weights.clone();
            daily.push(row);
        }
        fills.extend(
            answer
                .result_tables
                .asset_fill_ledger
                .into_iter()
                .filter(|f| !seed || !f["Time"].as_str().unwrap().starts_with(&prior)),
        );
        eprintln!("{year} {} rows, {} fills", daily.len(), fills.len());
    }
    assert_eq!(daily.len(), dates.len() - first);
    let count = equity.len();
    let perf = run_metrics_batch(MetricsBatchInput {
        time_unit: 252,
        risk_free_rate: 0.,
        backtest_ids: vec!["audit:single_backtest:fixed".into()],
        bah_equity: equity.clone(),
        equity,
        session_labels: labels,
        close: vec![],
        trade_actions: vec![Some(0.); count],
        trade_returns: vec![None; count],
        position_size: vec![Some(0.); count],
        group_start: vec![0],
        group_end: vec![count],
    })
    .unwrap();
    let report = json!({"diagnostic_only":true,"reader":mode,"yearly":yearly,"universe":symbols,"signals":signals,"daily":daily,"fills":fills,"metrics":perf.metrics[0]});
    fs::File::create_new(out.join("audit.json"))
        .unwrap()
        .write_all(&serde_json::to_vec(&report).unwrap())
        .unwrap();
}
#[test]
fn precision_profiles_are_explicit() {
    assert_eq!(price("90.94000244140625", "nearest"), 90.94000244140625);
    assert_eq!(
        price("90.94000244140625", "decimal_accumulator_v1"),
        90.94000244140624
    );
}
#[test]
#[should_panic]
fn invalid_quote_is_rejected() {
    price("NaN", "decimal_accumulator_v1");
}
