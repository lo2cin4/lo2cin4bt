//! Long materialized results must preserve the full ledger and release all scratch files.
use crate::{
    ml_alpha::{discover_and_backtest, synthetic_request, Allocation, ModelSpec},
    run_daily_rank_accounting,
    static_exchange_calendars::{static_sessions_in_range, StaticCalendarId, StaticSessionWindow},
    AccountingConfig,
};
use serde_json::json;
use std::{env, process::Command};

const DAYS: usize = 3006;

fn sessions() -> Vec<StaticSessionWindow> {
    let mut grid = static_sessions_in_range(
        StaticCalendarId::Xnys,
        "2013-01-01".parse().unwrap(),
        "2024-12-31".parse().unwrap(),
    )
    .unwrap();
    grid.truncate(DAYS);
    assert_eq!(grid.len(), DAYS);
    grid
}

// Run each case in a process with a private scratch directory. Mutating TEMP
// in the test runner would race every other test using a temporary database.
fn isolated(name: &str, run: impl FnOnce()) {
    if env::var_os("LEDGER_TEST_CHILD").is_some() {
        run();
        return;
    }
    let scratch = tempfile::tempdir().unwrap();
    let output = Command::new(env::current_exe().unwrap())
        .args(["--exact", &format!("trade_ledger::long_runs::{name}")])
        .env("LEDGER_TEST_CHILD", "1")
        .env("TEMP", scratch.path())
        .env("TMP", scratch.path())
        .env("TMPDIR", scratch.path())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let leftovers: Vec<_> = scratch.path().read_dir().unwrap().collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

#[test]
fn twelve_year_ml_alpha() {
    isolated("twelve_year_ml_alpha", || {
        let root = tempfile::tempdir().unwrap();
        let mut request = synthetic_request(
            root.path(),
            "etfs",
            StaticCalendarId::Xnys,
            &["QQQ", "SPY", "TLT", "GLD"],
            &sessions(),
            2500,
        )
        .unwrap();
        request.model = ModelSpec::Ridge { l2: 1. };
        request.meta = None;
        request.bet_steps = None;
        request.fold_policy.fold_bars = 500;
        request.execution.allocation = Allocation::TopPositive(2);
        assert_eq!(
            request.market.bars.values().map(Vec::len).sum::<usize>(),
            12024
        );
        let study = discover_and_backtest(&request, &root.path().join("signal")).unwrap();
        let result = study.backtest;
        assert_eq!(result.result_validation.status, "valid");
        assert_eq!(result.days, DAYS);
        assert_eq!(result.checkpoints, 2 * DAYS);
        assert!(result.result_tables.asset_fill_ledger.len() > 9000);
        assert_eq!(
            result.result_tables.asset_ledger_summary[0]["Valuation_count"],
            DAYS
        );
    });
}

#[test]
fn twelve_year_cross_asset_ratio() {
    isolated("twelve_year_cross_asset_ratio", || {
        let dates: Vec<_> = sessions().into_iter().map(|s| s.session_label).collect();
        let close: Vec<_> = (0..DAYS)
            .flat_map(|i| [100 + i % 7, 110 + i % 11, 60 + i % 5])
            .collect();
        let input = json!({
            "config": AccountingConfig::default(),
            "dates": dates, "symbols": ["SPY", "XLY", "XLP"], "close": close,
            "top_n": 3, "rank_by": "ratio",
            "feature_specs": [{"name":"ratio", "op":"cross_asset.ratio",
                "numerator_symbol":"XLY", "denominator_symbol":"XLP", "field":"close"}]
        });
        let result = run_daily_rank_accounting(serde_json::from_value(input).unwrap()).unwrap();
        assert_eq!(result.result_validation.status, "valid");
        assert_eq!(result.days, DAYS);
        let tables = result.result_tables;
        assert_eq!(tables.holdings.len(), 9018);
        assert_eq!(tables.asset_pnl_ledger.len(), 9018);
        for (i, row) in tables.holdings.chunks_exact(3).enumerate() {
            let ratio = close[3 * i + 1] as f64 / close[3 * i + 2] as f64;
            assert!(row.iter().all(|r| r["Score"].as_f64() == Some(ratio)));
        }
    });
}
