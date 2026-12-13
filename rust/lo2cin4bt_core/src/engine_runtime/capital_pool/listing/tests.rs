use super::*;

fn group(first_open_ms: i64, lags: &[usize]) -> Group {
    Group {
        first_open_ms,
        sleeves: lags
            .iter()
            .map(|&lag| DropRule {
                lag,
                threshold: 0.03,
                hold_bars: 2,
            })
            .collect(),
    }
}

fn minute(open_ms: i64, close: f64) -> Minute {
    let close_ms = open_ms + MINUTE - 1;
    Minute {
        open_ms,
        close_ms,
        available_ns: ns(close_ms).unwrap(),
        close,
    }
}

fn signals_only(_: Phase, _: &[SleeveStep], _: &[Atom]) -> Result<Vec<Update>, String> {
    Ok(Vec::new())
}

#[test]
fn staggered_listing_preserves_wallets_and_restarts_on_both_sides_of_warmup() {
    let first = 420 * MINUTE;
    let groups = [
        group(0, &[1, 5]),
        group(0, &[5, 5, 1]),
        group(first, &[5, 5, 1]),
        group(0, &[5, 5, 1]),
    ];
    let seed = 100_000 * super::super::ATOMS_PER_UNIT + 3;
    let mut pool = MinutePool::new(seed, 0, &groups).unwrap();
    let initial = pool.balances().to_vec();
    let reserve = total(&initial[5..8]).unwrap();
    let mut replay = pool.clone();
    for i in 0..430 {
        let at = i * MINUTE;
        let mut bars = [Some(minute(at, 100.)); 4];
        bars[2] = (at >= first).then(|| minute(at, if i >= 425 { 96. } else { 100. }));
        if matches!(i, 0 | 419 | 420 | 421 | 425 | 426 | 427 | 428) {
            replay = MinutePool::restore(&replay.checkpoint().unwrap(), seed, 0, &groups).unwrap();
        }
        let result = pool.step(at, &bars, signals_only).unwrap();
        assert_eq!(replay.step(at, &bars, signals_only).unwrap(), result);
        assert_eq!(pool.balances(), initial);
        for edge in &result {
            assert_eq!(edge.listed + edge.prelisting_idle, seed);
            assert_eq!(edge.prelisting_idle, if at < first { reserve } else { 0 });
            assert_eq!(edge.steps.len(), if at < first { 8 } else { 11 });
            if at < first {
                assert!(edge.steps.iter().all(|s| !(5..8).contains(&s.sleeve)));
                assert!(pool.history[2].is_empty());
                assert!(pool.clocks[5..8].iter().all(|c| c.cursor().is_none()));
            }
        }
        if at >= first {
            let open = &result[0].steps[5];
            let close = &result[1].steps[5];
            assert_eq!(close.bar, (i - 420) as u64);
            assert_eq!(close.trigger, (i >= 425).then_some(true));
            assert_eq!(result[1].steps[7].trigger, (i >= 421).then_some(i == 425));
            assert_eq!(
                open.action,
                match i {
                    426 => Some(Action::Enter(5)),
                    428 => Some(Action::Enter(7)),
                    _ => None,
                }
            );
            assert_eq!(
                close.action,
                match i {
                    427 => Some(Action::Exit(5)),
                    429 => Some(Action::Exit(7)),
                    _ => None,
                }
            );
        }
    }
    assert_eq!(pool.checkpoint().unwrap(), replay.checkpoint().unwrap());
}

#[test]
fn first_required_bar_and_every_live_minute_fail_atomically() {
    let groups = [group(0, &[1]), group(MINUTE, &[5])];
    let mut pool = MinutePool::new(101, 0, &groups).unwrap();
    let bar = Some(minute(0, 100.));
    let fresh = pool.checkpoint().unwrap();
    assert!(pool.step(0, &[bar, bar], signals_only).is_err());
    assert!(pool
        .step(0, &[bar, None], |_, _, _| Ok(vec![Update {
            sleeve: 1,
            kind: Kind::Enter,
            equity_delta: 0,
            initial_margin: 1
        }]))
        .is_err());
    assert_eq!(fresh, pool.checkpoint().unwrap());
    pool.step(0, &[bar, None], signals_only).unwrap();
    for i in 1..=7 {
        let at = i * MINUTE;
        let good = minute(at, 90.);
        let before = pool.checkpoint().unwrap();
        for bad in [
            None,
            Some(minute(at - MINUTE, 100.)),
            Some(minute(at + MINUTE, 100.)),
            Some(Minute {
                available_ns: good.available_ns + 1,
                ..good
            }),
            Some(Minute {
                available_ns: good.available_ns - 1,
                ..good
            }),
            Some(Minute {
                close_ms: good.close_ms + 1,
                ..good
            }),
            Some(minute(at, 0.)),
            Some(minute(at, -1.)),
            Some(minute(at, f64::NAN)),
            Some(minute(at, f64::INFINITY)),
        ] {
            assert!(pool.step(at, &[Some(good), bad], signals_only).is_err());
            assert_eq!(pool.checkpoint().unwrap(), before);
        }
        let rows = [Some(good); 2];
        assert!(pool.step(at + MINUTE, &rows, signals_only).is_err());
        pool.step(at, &rows, signals_only).unwrap();
        assert!(pool.step(at, &rows, signals_only).is_err());
    }
    let bytes = pool.checkpoint().unwrap();
    assert!(MinutePool::restore(&bytes, 101, 0, &[group(0, &[1]), group(0, &[5])]).is_err());
    let mut saved: Saved = serde_json::from_slice(&bytes).unwrap();
    saved.history[1][0].value = Some(0.);
    assert!(MinutePool::restore(&serde_json::to_vec(&saved).unwrap(), 101, 0, &groups).is_err());
}

#[test]
fn inactive_wallet_participates_in_deferred_monthly_transfer_without_a_tick() {
    let start = -3 * MINUTE;
    let groups = [group(start, &[1]), group(2 * MINUTE, &[1])];
    let mut pool = MinutePool::new(200, start, &groups).unwrap();
    for i in -3..=2 {
        let at = i * MINUTE;
        let rows = [
            Some(minute(at, if i == -3 { 100. } else { 90. })),
            (i >= 2).then(|| minute(at, 80.)),
        ];
        let [open, close] = pool
            .step(at, &rows, |_, steps, _| {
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
            })
            .unwrap();
        if i == 0 {
            assert!(open.settlement.transfer.is_none());
            assert_eq!((close.listed, close.prelisting_idle), (120, 100));
            pool = MinutePool::restore(&pool.checkpoint().unwrap(), 200, start, &groups).unwrap();
        }
        if i == 1 {
            let receipt = open.settlement.transfer.unwrap();
            assert_eq!((receipt.due_ms, receipt.executed_ms), (0, MINUTE));
            assert_eq!(receipt.delta, [-10, 10]);
            assert_eq!((open.listed, open.prelisting_idle), (110, 110));
            assert_eq!(open.steps.len(), 1);
        }
        if i == 2 {
            assert_eq!((open.listed, open.prelisting_idle), (220, 0));
            assert_eq!(close.steps[1].trigger, None);
        }
    }
}
