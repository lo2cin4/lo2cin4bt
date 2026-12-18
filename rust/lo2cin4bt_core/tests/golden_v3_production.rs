//! Wave C production contracts. All inputs are generated offline.
#[path = "common/feature_gap.rs"]
mod feature_gap;
#[path = "common/p1.rs"]
mod p1;

use arrow_array::Date32Array;
use lo2cin4bt_core::{
    factor_store::{
        read_factor, seal_factor, verify_future_perturbation_invariance, FactorError, FactorTable,
    },
    ml_alpha::{demo_request, read_signal, Allocation, DailyBar, ModelSpec, ResearchRequest},
    pit_pipeline::{read_pit, PitManifest, PitReadOptions},
    run_daily_rank_accounting,
    static_exchange_calendars::{static_sessions_in_range, StaticCalendarId, StaticSessionWindow},
    AccountingConfig,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
    sync::Arc,
};

fn success(out: Output) -> Value {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

fn sha(path: &Path) -> String {
    format!("{:x}", Sha256::digest(fs::read(path).unwrap()))
}

fn verify_commit(root: &Path, mut table: FactorTable) {
    let manifest = root.join("factor_manifest.json");
    let original = fs::read(&manifest).unwrap();
    let part = root.join(&table.manifest.parquet_relative_path);
    assert_eq!(sha(&part), table.manifest.parquet_sha256);
    // Reconstruct the commitment from descriptor bytes and tagged logical rows.
    let expected = std::mem::take(&mut table.manifest.content_hash);
    let mut digest = Sha256::new();
    digest.update(serde_json::to_vec(&table.manifest).unwrap());
    for row in table.rows {
        digest.update(row.decision_ts.to_be_bytes());
        match (row.visible_ts, row.value) {
            (Some(ts), Some(x)) => {
                digest.update([1]);
                digest.update(ts.to_be_bytes());
                digest.update(x.to_bits().to_be_bytes());
            }
            (None, None) => digest.update([0]),
            _ => panic!("inconsistent visibility"),
        }
    }
    assert_eq!(format!("{:x}", digest.finalize()), expected);
    table.manifest.content_hash = expected;
    table.manifest.spec.unit = "different".into();
    fs::write(&manifest, serde_json::to_vec(&table.manifest).unwrap()).unwrap();
    assert!(matches!(
        read_factor(root),
        Err(FactorError::ContentHashMismatch)
    ));
    fs::write(manifest, original).unwrap();
    let mut bytes = fs::read(&part).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    fs::write(part, bytes).unwrap();
    assert!(matches!(
        read_factor(root),
        Err(FactorError::ParquetHashMismatch)
    ));
}

#[test]
fn g44_p1_production_parquet_backfill_and_seal_factor_cli_golden() {
    use p1::{seal, snapshot, snapshot_with_tail, spec, DAY};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let path = root.join("p1.parquet");
    let dates = || Arc::new(Date32Array::from(vec![0, 0, 1, 2, 3]));
    snapshot(&path, dates());
    let mut request = spec("p1.parquet");
    request["source_sha256"] = json!(sha(&path));
    let mut strict = request.clone();
    strict.as_object_mut().unwrap().remove("backfill_lag_days");
    let receipt = success(seal(root, &strict, "strict"));
    assert!(receipt["backfill"].is_null());
    let strict = read_factor(&root.join("strict")).unwrap();
    assert_eq!(strict.rows.len(), 4);
    assert!(strict
        .rows
        .iter()
        .all(|r| r.value.is_none() && r.visible_ts.is_none()));

    let receipt = success(seal(root, &request, "sealed"));
    let store = root.join("sealed");
    let table = read_factor(&store).unwrap();
    assert_eq!(receipt["schema_version"], "factor_table.v1");
    assert_eq!(receipt["future_perturbation_verified"], true);
    assert!(table.manifest.future_perturbation_verified);
    assert_eq!(receipt["content_hash"], table.manifest.content_hash);
    assert_eq!(
        table.manifest.input_fingerprints.pit_data_sha256,
        sha(&path)
    );
    assert_eq!(
        receipt["backfill"],
        json!({"backfill_lag_days":1,"backfill_lag_rows":2})
    );
    assert_eq!(table.rows.len(), 4);
    assert_eq!(
        table.rows.iter().map(|r| r.value).collect::<Vec<_>>(),
        [None, Some(4.), Some(8.), Some(8.)]
    );
    assert_eq!(table.rows[1].visible_ts, Some(2 * DAY - 1));
    assert_eq!(table.rows[2].visible_ts, Some(3 * DAY - 1));

    // Only the later period changes. Stale source pins must reject it before publication.
    snapshot_with_tail(&path, dates(), -123.);
    assert!(!seal(root, &request, "stale").status.success());
    assert!(!root.join("stale").exists());
    request["source_sha256"] = json!(sha(&path));
    success(seal(root, &request, "changed"));
    let changed = read_factor(&root.join("changed")).unwrap();
    assert_eq!(changed.rows.len(), 4);
    for i in 0..2 {
        assert_eq!(
            table.rows[i].value.map(f64::to_bits),
            changed.rows[i].value.map(f64::to_bits)
        );
    }
    assert_eq!(changed.rows[2].value, Some(-246.));
    // Negative control: leaking even a signed zero through a future input fails admission.
    let error = verify_future_perturbation_invariance(
        &[1, 2],
        &[("x".into(), vec![Some(1.), Some(2.)])].into(),
        1,
        |x| Ok(vec![Some(0_f64.copysign(x["x"][1].unwrap())), None]),
    )
    .unwrap_err();
    assert!(matches!(
        error,
        FactorError::LookAhead {
            decision_ts: 1,
            cutoff_ts: 1
        }
    ));
    verify_commit(&store, table);
}

const DAYS: usize = 3006;

// Build a fresh four-symbol PIT panel. The release clock is the actual XNYS
// close, including shortened sessions. Only the fixture defines the cycle.
fn etf_request(root: &Path, grid: &[StaticSessionWindow]) -> ResearchRequest {
    use std::fmt::Write;
    let mut req = demo_request(root, "etfs").unwrap();
    let times: Vec<_> = grid
        .iter()
        .map(|s| s.close_utc.timestamp_nanos_opt().unwrap())
        .collect();
    let mut csv = String::from(concat!(
        "series_id,entity_id,obs_date,released_at,first_seen_at,",
        "available_at,revision_seq,is_final,value\n"
    ));
    for (offset, (symbol, bars)) in req.market.bars.iter_mut().enumerate() {
        bars.clear();
        for (i, s) in grid.iter().enumerate() {
            let phase = (i + offset) % 4;
            let open = 100. + ((i + offset) % 3) as f64;
            let up = matches!(phase, 0 | 3) != (i % 13 == 1);
            bars.push(DailyBar {
                session: s.session_label.clone(),
                open,
                close: open * if up { 1.02 } else { 0.98 },
            });
            let ts = s.close_utc.to_rfc3339();
            for (series, value) in [
                ("vix3m", 18 + phase),
                ("vix", 19),
                ("hy_oas", 2 + (i * 7 + offset) % 11),
                ("ig_oas", 1),
            ] {
                writeln!(
                    csv,
                    "{series},{symbol},{},{ts},{ts},{ts},1,true,{value}",
                    s.session_label
                )
                .unwrap();
            }
        }
    }
    let path = root.join("panel.csv");
    fs::write(&path, csv).unwrap();
    let pit = read_pit(&path, PitReadOptions::default()).unwrap();
    for (symbol, paths) in &mut req.factors {
        for (i, path) in paths.iter_mut().enumerate() {
            let template = read_factor(path).unwrap().manifest;
            let policy = PitManifest {
                schema_version: lo2cin4bt_core::pit_pipeline::PitVersion::V1,
                source_sha256: pit.source_sha256().into(),
                series: template.pit_policy,
            };
            *path = root.join(format!("long-{symbol}-{i}"));
            seal_factor(path, &template.spec, &pit, &policy, &times).unwrap();
        }
    }
    req.model = ModelSpec::Ridge { l2: 1. };
    req.meta = None;
    req.bet_steps = None;
    req.fold_policy.fold_bars = 500;
    req.fold_policy.holdout_start_ts = times[2500];
    req.execution.allocation = Allocation::TopPositive(2);
    req
}

fn long_alpha(root: &Path, grid: &[StaticSessionWindow]) {
    let req = etf_request(root, grid);
    assert_eq!(req.market.bars.len(), 4);
    assert!(req.market.bars.values().all(|bars| bars.len() == DAYS));
    let output = root.join("signal");
    let study = lo2cin4bt_core::ml_alpha::discover_and_backtest(&req, &output).unwrap();
    assert_eq!(study.missing_oos_feature_bars, 0);
    assert_eq!(
        read_signal(&output).unwrap().rows.len(),
        4 * (DAYS - 32 - 1)
    );
    let result = study.backtest;
    assert_eq!(result.result_validation.status, "valid");
    assert_eq!((result.days, result.checkpoints), (DAYS, 2 * DAYS));
    assert_eq!(
        result.result_tables.asset_ledger_summary[0]["Valuation_count"],
        DAYS
    );
    assert!(result.result_tables.asset_fill_ledger.len() > 9000);
    assert!(result
        .daily_events
        .iter()
        .map(|e| &e.date)
        .eq(grid.iter().map(|s| &s.session_label)));
}

fn long_ratio(grid: &[StaticSessionWindow]) {
    let dates: Vec<_> = grid.iter().map(|s| &s.session_label).collect();
    let close: Vec<_> = (0..DAYS)
        .flat_map(|i| [100 + i % 7, 110 + i % 11, 60 + i % 5])
        .collect();
    let input = json!({
        "config":AccountingConfig::default(),"dates":dates,"symbols":["SPY","XLY","XLP"],
        "close":close,"top_n":3,"rank_by":"ratio",
        "feature_specs":[{"name":"ratio","op":"cross_asset.ratio","numerator_symbol":"XLY",
            "denominator_symbol":"XLP","field":"close"}]
    });
    let result = run_daily_rank_accounting(serde_json::from_value(input).unwrap()).unwrap();
    assert_eq!(result.result_validation.status, "valid");
    assert_eq!(result.days, DAYS);
    let tables = result.result_tables;
    assert_eq!(tables.holdings.len(), 3 * DAYS);
    assert_eq!(tables.asset_pnl_ledger.len(), 3 * DAYS);
    for (i, rows) in tables.holdings.chunks_exact(3).enumerate() {
        let expected = close[3 * i + 1] as f64 / close[3 * i + 2] as f64;
        for row in rows {
            assert_eq!(row["Time"], grid[i].session_label);
            assert!(
                (row["Score"].as_f64().unwrap() - expected).abs() < 1e-12,
                "day {i}"
            );
        }
    }
}

fn empty(dir: &Path) {
    let leftovers: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert!(leftovers.is_empty(), "ledger scratch files: {leftovers:?}");
}

fn check_publication(dir: &Path) {
    for item in fs::read_dir(dir).unwrap() {
        let path = item.unwrap().path();
        if path.is_dir() {
            check_publication(&path);
        } else {
            let name = path.file_name().unwrap().to_str().unwrap();
            assert!(
                !name.contains(".in_progress.sqlite3") && !name.ends_with(".tmp"),
                "unpublished ledger file: {path:?}"
            );
        }
    }
}

#[test]
fn g45_twelve_year_multi_etf_staged_ledger_golden() {
    // Redirect process-wide scratch only in an isolated test process. Keep
    // published evidence outside that directory so cleanup cannot hide leaks.
    const CHILD: &str = "LO2CIN4BT_G45_OUTPUT";
    if let Some(output) = std::env::var_os(CHILD) {
        let grid = static_sessions_in_range(
            StaticCalendarId::Xnys,
            "2013-01-01".parse().unwrap(),
            "2024-12-31".parse().unwrap(),
        )
        .unwrap();
        let sessions = &grid[..DAYS];
        assert!(sessions[DAYS - 1].session_label.starts_with("2024-"));
        long_alpha(Path::new(&output), sessions);
        empty(&std::env::temp_dir());
        long_ratio(sessions);
        empty(&std::env::temp_dir());
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let out = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "g45_twelve_year_multi_etf_staged_ledger_golden"])
        .env(CHILD, root.path())
        .env("TEMP", scratch.path())
        .env("TMP", scratch.path())
        .env("TMPDIR", scratch.path())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    empty(scratch.path());
    check_publication(root.path());
}

fn missing_tail(root: &Path, first: usize) -> Output {
    let mut req = demo_request(root, "btc").unwrap();
    req.fold_policy.horizon_bars = 3;
    feature_gap::cut_features(root, &mut req, "BTC", first, 95);
    let path = root.join("research.json");
    fs::write(&path, serde_json::to_vec(&req).unwrap()).unwrap();
    Command::new(env!("CARGO_BIN_EXE_engine_service_cli"))
        .arg("ml-alpha")
        .arg(path)
        .arg(root.join("signal"))
        .output()
        .unwrap()
}

#[test]
fn g46_missing_oos_feature_graceful_degradation_and_fail_closed_golden() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let study = success(missing_tail(root, 67));
    assert_eq!(study["missing_oos_feature_bars"], 26);
    assert_eq!(study["oos"]["development"]["count"], 35);
    assert_eq!(study["oos"]["holdout"]["count"], 0);
    let signal = read_signal(&root.join("signal")).unwrap();
    assert_eq!(
        signal.manifest.source.missing_feature_origins["BTC"],
        (67..93).collect::<Vec<_>>()
    );
    let bt = &study["backtest"];
    assert_eq!(bt["result_validation"]["status"], "valid");
    let checkpoints = bt["events"].as_array().unwrap();
    assert_eq!(checkpoints.len(), 192);
    assert!(checkpoints[..136]
        .iter()
        .any(|e| e["gross_exposure"].as_f64().unwrap() > 0.));
    // A missing decision at close 67 must flatten at the next open, even
    // when the preceding signal would otherwise be held for three sessions.
    for event in &checkpoints[2 * 68..] {
        assert_eq!(event["gross_exposure"].as_f64().unwrap().to_bits(), 0);
    }
    for key in ["equity_curve", "execution_equity_curve"] {
        let curve = bt["result_tables"][key].as_array().unwrap();
        assert_eq!(curve.len(), 96);
        for row in &curve[68..] {
            assert_eq!(row["Gross_exposure"].as_f64().unwrap().to_bits(), 0);
        }
    }
    let closes = bt["daily_events"].as_array().unwrap();
    assert_eq!(closes.len(), 96);
    let (mut peak, mut worst) = (0_f64, 0_f64);
    for close in closes {
        let nav = close["equity_after_trade"].as_f64().unwrap();
        peak = peak.max(nav);
        worst = worst.min(nav / peak - 1.);
    }
    assert!(worst < 0.);
    assert!((bt["max_drawdown"].as_f64().unwrap() - worst).abs() < 1e-14);
    let all = tempfile::tempdir().unwrap();
    let out = missing_tail(all.path(), 32);
    assert!(!out.status.success());
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(error.contains("no valid OOS predictions"), "{error}");
    assert!(!all.path().join("signal/signal_manifest.json").exists());
}
