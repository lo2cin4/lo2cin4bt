//! v2.5.0–v2.5.1 goldens against public core entry points and published evidence.
#[path = "common/cross_asset.rs"]
mod cross_asset;
#[path = "common/historical_cutoff.rs"]
mod historical_cutoff;

use lo2cin4bt_core::composition::{
    compose, periodic, AllocationMode, CompositionConfig, CompositionInput, NavObservation,
    SamplingPeriod, SourceIdentity, StrategySource, ValuationMode, CONTRACT,
};

fn source(id: &str, weight_bps: u32, times: &[i64], nav: &[f64]) -> StrategySource {
    assert_eq!(times.len(), nav.len());
    StrategySource {
        identity: SourceIdentity {
            run_id: format!("run_{id}"),
            candidate_id: format!("{id}:single_backtest:fixed"),
            result_hash: "a".repeat(64),
            parameter_hash: "b".repeat(64),
            data_version: "golden".into(),
        },
        weight_bps,
        period: SamplingPeriod::Fixed { seconds: 86_400 },
        valuation_currency: "USD".into(),
        cash_flow_adjusted: true,
        observations: times
            .iter()
            .zip(nav)
            .map(|(&time_ms, &nav)| NavObservation {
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
            })
            .collect(),
        closed_asset_trades: None,
        attribution: None,
    }
}

fn close(actual: f64, expected: f64) {
    assert!((actual - expected).abs() < 1e-12, "{actual} != {expected}");
}

#[test]
fn g43_cross_asset_ratio_xly_xlp_filter_golden() {
    use cross_asset::*;
    use historical_cutoff::{execute, execute_with, fill_records};
    use serde_json::json;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let config = strategy();
    let fields = &config["computed_fields"];
    for (name, expected) in [
        ("xly_xlp_ratio", XLY.map(|v| v as f64 / 60.0)),
        ("xly_xlp_spread", XLY.map(|v| v as f64 - 60.0)),
    ] {
        let result = rank(fields, name).unwrap();
        let scores = &result.result_tables.holdings;
        assert_eq!(scores.len(), 3 * expected.len());
        for (row, value) in scores.chunks_exact(3).zip(expected) {
            for cell in row {
                close(cell["Score"].as_f64().unwrap(), value);
            }
        }
    }

    // Actual cash ledger and fill lineage from a fully synthetic, sealed run.
    // The first signal hits the threshold exactly. The last has no next open.
    execute_with(root, "g43", &config, || Bars, false).unwrap();
    let fills = fill_records(root, "g43");
    let timing = fill_timing(root);
    assert_eq!(fills.len(), 3);
    assert_eq!(timing.len(), 3);
    let sessions = sessions();
    for (i, (t, reason, side, shares, held)) in [
        (0, "entry", "Buy", 10_000_i64, 10_000_i64),
        (2, "exit", "Sell", 10_000, 0),
        (4, "entry", "Buy", 9_727, 9_727),
    ]
    .into_iter()
    .enumerate()
    {
        let fill = &fills[i];
        let link = &timing[i];
        let signal = &link["selection"];
        let next_open = sessions[t + 1]
            .open_utc
            .timestamp_nanos_opt()
            .unwrap()
            .to_string();
        assert_eq!(signal["decision_session"], sessions[t].session_label);
        assert_eq!(
            signal["decision_available_ns"],
            sessions[t].close_utc.timestamp_nanos_opt().unwrap()
        );
        close(
            signal["inputs"]["xly_xlp_ratio"].as_f64().unwrap(),
            XLY[t] as f64 / 60.0,
        );
        assert_eq!(link["reason"], reason);
        assert_eq!(link["fill_price_field"], "open");
        assert_eq!(link["activation_at"], next_open);
        assert_eq!(
            link["target_weights"]["SPY"].as_f64(),
            Some(if held == 0 { 0.0 } else { 1.0 })
        );
        assert_eq!(link["target_weights"]["XLY"], 0);
        assert_eq!(link["target_weights"]["XLP"], 0);
        assert_eq!(fill["event_time_ns"], next_open);
        assert_eq!(fill["instrument"], "SPY");
        assert_eq!(fill["side"], side);
        assert_eq!(fill["price_atoms"], (SPY_OPEN[t + 1] * 1000).to_string());
        assert_eq!(fill["quantity_atoms"], (shares * 1_000_000).to_string());
        assert_eq!(
            fill["position_quantity_atoms"],
            (held * 1_000_000).to_string()
        );
    }

    for (index, key) in [(0, "denominator_symbol"), (1, "left_symbol")] {
        let mut invalid = config.clone();
        invalid["computed_fields"][index][key] = json!("UNKNOWN");
        // No transport may be constructed during admission. The raw rank
        // producer independently binds symbols even without service preflight.
        let preflight = execute(root, &format!("unknown-{index}"), &invalid, None).unwrap_err();
        let runtime = rank(&invalid["computed_fields"], "xly_xlp_ratio").unwrap_err();
        for error in [preflight, runtime.to_string()] {
            assert!(error.contains("UNKNOWN"), "{error}");
        }
    }

    for action in [0, 1] {
        let mut same_bar = config.clone();
        same_bar["fill_model"]["actions"][action]["offset_bars"] = json!(0);
        let error = execute(root, &format!("same-bar-{action}"), &same_bar, None).unwrap_err();
        assert!(
            error.contains("offset_bars=0 action lacks one sealed reference proof")
                || error.contains("cash signals require one entry and one exit at the next open"),
            "{error}"
        );
    }
    let mut late_sizing = config.clone();
    late_sizing["simulation"]["cash_quantity_capability"]["execution_timing"]["reference_policy"] =
        json!("decision_completed_close");
    let error = execute(root, "late-sizing", &late_sizing, None).unwrap_err();
    assert!(error.contains("previous_completed_close"), "{error}");

    // Zero volume is a legal raw observation. Zero prices are rejected at ingress.
    let mut volume = fields.clone();
    volume[0]["field"] = json!("volume");
    let result = rank(&volume, "xly_xlp_ratio").unwrap();
    assert!(result.events[1].ranked_indices.is_empty());
    let exits: Vec<_> = result
        .result_tables
        .rebalance_trades
        .iter()
        .filter(|r| r["Time"] == result.events[1].date)
        .collect();
    assert_eq!(exits.len(), 3);
    assert!(exits.iter().all(|r| r["Score"].is_null()));
    assert_eq!(result.events[2].ranked_indices.len(), 3);
}

#[test]
fn g39_strategy_correlation_matrix_golden() {
    // Returns in eighths: A = B = (-3,1,2), C = -A, D = (-1,5,-4).
    // A and D have zero means and dot product zero, but their rank orders
    // (1,2,3) and (2,3,1) have correlation -1/2.
    let times = [0, 1, 2, 3].map(|day| day * 86_400_000);
    let mut input = CompositionInput {
        config: CompositionConfig {
            schema_version: CONTRACT.into(),
            mode: AllocationMode::InitialOnly,
            rebalance_schedule: None,
            rebalance_fee_bps: 0,
            risk_free_rate_annual: 0.0,
            rolling_window: 3,
            rolling_pairs: vec![],
            valuation_mode: ValuationMode::UnconvertedReturnIndex,
        },
        sources: vec![
            source("A", 2500, &times, &[256., 160., 180., 225.]),
            source("B", 2500, &times, &[512., 320., 360., 450.]),
            source("C", 2500, &times, &[256., 352., 308., 231.]),
            source("D", 2500, &times, &[256., 224., 364., 182.]),
        ],
    };
    let run = |data| compose(data, &|| false, &|_, _, _| {});
    let matrix = run(input.clone()).unwrap().correlation_matrix.unwrap();
    assert_eq!(
        (matrix.overlap_return_count, matrix.valid_pair_count),
        (3, 6)
    );

    // Centered drawdowns at the three return endpoints, up to scale:
    // A = B = (-17,-5,22), C = (5,1,-6), D = (2,5,-7).
    let ac = -222.0 / (798_f64 * 62.0).sqrt();
    let ad = -213.0 / (798_f64 * 78.0).sqrt();
    let cd = 57.0 / (62_f64 * 78.0).sqrt();
    for (grid, ac, ad, cd) in [
        (&matrix.pearson, -1., 0., 0.),
        (&matrix.spearman, -1., -0.5, 0.5),
        (&matrix.drawdown, ac, ad, cd),
    ] {
        let expected = [
            [1., 1., ac, ad],
            [1., 1., ac, ad],
            [ac, ac, 1., cd],
            [ad, ad, cd, 1.],
        ];
        assert_eq!(grid.len(), 4);
        for (i, row) in grid.iter().enumerate() {
            assert_eq!(row.len(), 4);
            assert_eq!(row[i], Some(1.0));
            for (j, &cell) in row.iter().enumerate() {
                assert_eq!(cell, grid[j][i]);
                let value = cell.unwrap();
                assert!((-1.0..=1.0).contains(&value));
                close(value, expected[i][j]);
            }
        }
    }
    assert_eq!(matrix.pearson[0], [Some(1.), Some(1.), Some(-1.), Some(0.)]);

    // Only two common closes. Even the diagonal is undefined for one return.
    input.sources[3].observations.drain(..2);
    let short = run(input.clone()).unwrap().correlation_matrix.unwrap();
    assert_eq!((short.overlap_return_count, short.valid_pair_count), (1, 0));
    assert!(short.average_pairwise_correlation.is_none());
    assert!(short.min_pairwise_correlation.is_none() && short.max_pairwise_correlation.is_none());
    assert!(short.diversification_ratio.is_none());
    for grid in [short.pearson, short.spearman, short.drawdown] {
        assert_eq!(grid, vec![vec![None; 4]; 4]);
    }
    input.sources[0].observations.truncate(2);
    assert!(run(input)
        .unwrap_err()
        .to_string()
        .contains("no common effective date range"));
}

#[test]
fn g40_auditable_historical_cutoff_and_sh_reverse_split_golden() {
    use chrono::{DateTime, Utc};
    use historical_cutoff::*;
    use std::cell::Cell;

    const BASIS: &str = "2026-12-14";
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let calls = Cell::new(0);
    let chart = || Chart {
        cutoff: BASIS,
        ..fixture(&calls)
    };
    let mut gld = config("GLD", START);
    gld.pointer_mut(POLICY).unwrap()["basis_asof_date"] = BASIS.into();

    // The response also contains a Dec 15 partial bar and split. Only Dec 14
    // belongs to the validation tail, and neither date belongs to scoring.
    let before = Utc::now();
    execute(root, "gld", &gld, Some(chart())).unwrap();
    let after = Utc::now();
    let dir = bundle(root, "gld");
    let manifest = read(dir.join("manifest.json"));
    let stock = &manifest["tables"]["stock_basis_action_evidence"];
    let policy = &stock["stock_price_basis_policy"];
    let tail = &policy["basis_tail"];
    assert_eq!(tail["basis_asof_policy"], "historical_cutoff");
    assert_eq!(tail["score_end"], "2026-12-11");
    assert_eq!(tail["end_exclusive"], "2026-12-12T00:00:00+00:00");
    assert_eq!(policy["basis_asof"], BASIS);
    assert_eq!(tail["required_end_exclusive"], "2026-12-15T00:00:00+00:00");
    let retrieved = tail["retrieved_at_utc"]
        .as_str()
        .unwrap()
        .parse::<DateTime<Utc>>()
        .unwrap();
    assert!((before..=after).contains(&retrieved));
    assert_eq!(
        tail["retrieved_at_utc"],
        policy["source_cache_units"][0]["retrieved_at_utc"]
    );
    assert_eq!(manifest["tables"]["execution_rows"]["row_count"], 7);
    assert_eq!(stock["row_count"], 8);
    assert_eq!(actions(&dir), [("2026-12-10".into(), 0., 0.25)]);

    for (missing, date, fields) in [
        ("first", START, "[open, high, low, close, volume, adjclose]"),
        ("2026-12-10", "2026-12-10", r#"["close", "adjclose"]"#),
        (BASIS, BASIS, r#"["close", "adjclose"]"#),
    ] {
        let bad = Chart {
            missing: Some(missing),
            ..chart()
        };
        let error = execute(root, &format!("bad-{date}"), &gld, Some(bad)).unwrap_err();
        for detail in [
            "yahoo_required_bar_missing_fields",
            "symbol=GLD",
            &format!("date={date}"),
            &format!("missing_fields={fields}"),
            "required_range=2026-12-03..2026-12-15 (end exclusive)",
        ] {
            assert!(error.contains(detail), "missing {detail} in {error}");
        }
    }

    let mut sh = config("SH", START);
    let split = Chart {
        split: Some("2026-12-10"),
        ..fixture(&calls)
    };
    execute(root, "sh", &sh, Some(split)).unwrap();
    assert_eq!(
        actions(&bundle(root, "sh")),
        [("2026-12-10".into(), 0.25, 0.)]
    );
    let values = marks(root, "sh");
    assert_eq!(values.len(), 7);
    // Dec 9 and 10. Quantity, price and money use 6, 2 and 8 decimal places.
    const MILLION: i128 = 1_000_000 * 100_000_000;
    for (row, shares, dollars) in [(values[4], 40_000, 25), (values[5], 10_000, 100)] {
        let [quantity, price, market, cash, nav] = row;
        assert_eq!((quantity, price), (shares * 1_000_000, dollars * 100));
        assert_eq!(quantity * price, market);
        assert_eq!((market, cash, nav), (MILLION, 0, MILLION));
    }
    assert_eq!(values[5][4] as f64 / values[4][4] as f64 - 1., 0.0);

    // pin sets data.sealed_bundle_reuse. With None, constructing any
    // transport (even before the first fetch) panics.
    assert_eq!(calls.get(), 5);
    for (id, config) in [("gld", &mut gld), ("sh", &mut sh)] {
        let replay = format!("{id}-offline");
        pin(root, id, config);
        execute(root, &replay, config, None).unwrap();
        let sealed = |run| read(bundle(root, run).join("manifest.json"));
        assert_eq!(sealed(id), sealed(&replay));
        assert_eq!(marks(root, id), marks(root, &replay));
        let original = fills(root, id);
        assert!(!original.is_empty());
        assert_eq!(original, fills(root, &replay));
    }
}

#[test]
fn g41_periodic_rebalance_and_matched_cash_control_golden() {
    use chrono::{DateTime, Utc};
    use lo2cin4bt_core::static_exchange_calendars::StaticCalendarId;
    use periodic::{compare, PeriodicConfig, PortfolioRow, SessionSchedule, SourceKey};

    const RATE: f64 = 0.0005;
    // Independent XNYS closes straddling the New Year's Day holiday.
    let times = ["2025-12-31T21:00:00Z", "2026-01-02T21:00:00Z"]
        .map(|t| t.parse::<DateTime<Utc>>().unwrap().timestamp_millis());
    let pair = |a, b| {
        [
            source("A", 5000, &times, &[100., a]),
            source("B", 5000, &times, &[100., b]),
        ]
    };
    let key = |id| SourceKey {
        run_id: format!("run_{id}"),
        candidate_id: format!("{id}:single_backtest:fixed"),
    };
    let config = PeriodicConfig {
        calendar_id: StaticCalendarId::Xnys,
        start_date: "2025-12-31".into(),
        end_date: "2026-01-02".into(),
        schedule: SessionSchedule::Quarterly,
        initial_capital: 100.0,
        rebalance_fee_bps: 5.0,
        risk_free_rate_annual: 0.0,
        cash_replacements: vec![key("B")],
    };
    let run = |cfg: &PeriodicConfig, sources: &[StrategySource]| {
        let rows = compare("g41", cfg, sources, &|| false)
            .unwrap()
            .report
            .sessions;
        let [seed, event]: [periodic::SessionRow; 2] = rows.try_into().unwrap();
        assert!(!seed.rebalance && event.rebalance);
        assert_eq!(event.date, "2026-01-02");
        assert_eq!(event.time_ms, times[1]);
        event
    };
    let check = |row: &PortfolioRow, expected_net: f64, exempt: [bool; 2]| {
        close(row.nav, expected_net);
        close(row.nav + row.fee, 150.);
        assert_eq!(row.sleeves.len(), 2);
        let mut fees = 0.;
        for ((sleeve, before), cash) in row.sleeves.iter().zip([100., 50.]).zip(exempt) {
            assert_eq!(sleeve.before_value, before);
            assert_eq!(sleeve.fee_exempt, cash);
            close(sleeve.after_value, 0.5 * expected_net);
            let trade = 0.5 * expected_net - before;
            close(sleeve.buy, trade.max(0.));
            close(sleeve.sell, (-trade).max(0.));
            if cash {
                assert_eq!((sleeve.nav, sleeve.fee), (1., 0.));
            } else {
                close(sleeve.fee, RATE * trade.abs());
                fees += RATE * trade.abs();
            }
        }
        close(row.fee, fees);
    };

    // A doubles. With both legs taxable the absolute transfers sum to 50.
    let sources = pair(200., 100.);
    let event = run(&config, &sources);
    check(&event.strategy, 150. - RATE * 50., [false, false]);
    let net = event.strategy.nav;
    close(
        net + RATE * ((0.5 * net - 100.).abs() + (0.5 * net - 50.).abs()),
        150.,
    );

    // B replaced: only the sale from 100 is taxable.
    check(
        &event.cash_control,
        (150. - RATE * 100.) / (1. - RATE / 2.),
        [false, true],
    );

    // A replaced: zero-interest cash must start at 100 to stay at 100.
    // B halves to 50, so the only taxable transfer is the purchase from 50.
    let cash_first = PeriodicConfig {
        initial_capital: 200.,
        cash_replacements: vec![key("A")],
        ..config.clone()
    };
    let control = run(&cash_first, &pair(200., 50.)).cash_control;
    check(
        &control,
        (150. + RATE * 50.) / (1. + RATE / 2.),
        [true, false],
    );
    close(control.nav + RATE * (0.5 * control.nav - 50.).abs(), 150.);

    let flat = run(&config, &pair(100., 100.));
    for row in [flat.strategy, flat.cash_control] {
        assert_eq!((row.turnover, row.fee, row.nav), (0., 0., 100.));
    }
    let reject = |sources: &[StrategySource]| {
        compare("g41", &config, sources, &|| false)
            .unwrap_err()
            .to_string()
    };
    assert!(reject(&sources[..1]).contains("missing strategy leg run_B"));
    // The replaced source must still supply an exact close for the strategy.
    for shift in [0, 86_400_000] {
        let mut broken = sources.clone();
        let rows = &mut broken[1].observations;
        if shift == 0 {
            rows.pop();
        } else {
            rows[1].time_ms += shift;
            rows[1].valid_until_ms += shift;
        }
        let error = reject(&broken);
        assert!(
            error.contains("run_B") && error.contains("2026-01-02"),
            "{error}"
        );
    }
}

fn historical_release(heading: &str) -> bool {
    let version = heading
        .split_whitespace()
        .next()
        .unwrap_or("")
        .trim_matches(['[', ']']);
    let mut parts = version.split('.').map(str::parse::<u32>);
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(Ok(major)), Some(Ok(minor)), Some(Ok(patch)), None) => {
            (major, minor, patch) <= (2, 5, 0)
        }
        _ => false,
    }
}

fn retired_label(line: &str) -> bool {
    let text = line.to_ascii_lowercase().replace(['–', '—'], "-");
    let boundary = |rest: &str| !rest.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_');
    // Include the CP950-damaged UTF-8 spellings as well as the original text.
    text.contains("量化積木")
        || text.contains("?\u{e431}?蝛\u{f698}\u{ebed}")
        || ["積木組", "蝛\u{f698}\u{ebed}蝯?"].iter().any(|label| {
            text.split(label).skip(1).any(|suffix| {
                suffix
                    .trim_start()
                    .strip_prefix(['a', 'b', 'c', 'd'])
                    .is_some_and(boundary)
            })
        })
        || ["block groups a-d", "block groups a?\u{e626}"]
            .iter()
            .any(|label| text.split(label).skip(1).any(boundary))
        || text.contains("積木（a-d 組）")
}

#[test]
fn g42_five_category_blk_taxonomy_contract_guard() {
    use std::{collections::BTreeSet, fs, path::Path};

    // The authoring guides must each teach the complete contract. Other
    // skills (e.g. performance analysis) only need the retired-label check.
    let mut guides = BTreeSet::from([
        "skills/lo2cin4bt-strategy-builder/SKILL.md",
        "skills/lo2cin4bt/references/computed-field-building-blocks.md",
        "skills/lo2cin4bt/references/strategy-authoring-template.md",
        "skills/lo2cin4bt/references/strategy-config-fields.md",
        "docs/ai/AI_MANUAL_SKILL.md",
        "docs/rust-fast-path-coverage.md",
        "scripts/portable-ai/docs/ai/AI_MANUAL_SKILL.md.in",
        "scripts/portable-ai/skills/lo2cin4bt-strategy-builder/SKILL.md.in",
    ]);
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    // No Git, Python, or access to local workspaces and build products.
    let mut pending = [
        "skills",
        "docs",
        "agents",
        "scripts/portable-ai",
        "AGENTS.md",
        "README.md",
        "README.en.md",
        "Troubleshooting.md",
        "app/contracts/README.md",
        "backtester/README.md",
        "backtester/contracts/audit-output/README.md",
        "backtester/contracts/ops/README.md",
        "backtester/contracts/runtime/README.md",
        "dataloader/README.md",
        "plotter/README.md",
        "plotter/web/public/fonts/shippori-mincho/README.md",
        "rust/lo2cin4bt_core/src/composition/README.md",
        "rust/lo2cin4bt_core/src/composition_files/README.md",
        "rust/lo2cin4bt_core/src/trade_ledger/README.md",
        "scripts/README.md",
        "verification/README.md",
        "verification/benchmarks/README.md",
        "verification/fixtures/README.md",
        "workspace/README.md",
    ]
    .map(String::from)
    .to_vec();
    while let Some(path) = pending.pop() {
        let file = root.join(&path);
        if file.is_dir() {
            for entry in fs::read_dir(file).unwrap() {
                let entry = entry.unwrap();
                let name = entry.file_name().into_string().unwrap();
                let child = format!("{path}/{name}");
                if !matches!(
                    child.as_str(),
                    "docs/archive" | "docs/private" | "docs/local" | "docs/drafts"
                ) && (entry.file_type().unwrap().is_dir()
                    || name.ends_with(".md")
                    || name.ends_with(".md.in"))
                {
                    pending.push(child);
                }
            }
            continue;
        }
        let doc = fs::read_to_string(file).unwrap_or_else(|error| panic!("{path}: {error}"));
        let mut historical = false;
        for (i, line) in doc.lines().enumerate() {
            if path == "docs/CHANGELOG.md" {
                if let Some(heading) = line.strip_prefix("## ") {
                    historical = historical_release(heading);
                }
            }
            assert!(
                historical || !retired_label(line),
                "{path}:{} retired taxonomy",
                i + 1
            );
        }
        if guides.remove(path.as_str()) {
            let tokens = |text: &str| {
                text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
                    .map(String::from)
                    .collect::<BTreeSet<_>>()
            };
            let declarations = tokens(&doc);
            for prefix in ["BLK-DATA-", "BLK-FAC-", "BLK-RISK-", "BLK-SIZE-", "BLK-BT-"] {
                assert!(declarations.contains(prefix), "{path} missing {prefix}");
            }
            let rule = [
                "unsupported_needs_new_building_block",
                "missing_drawer",
                "missing_block_id",
            ];
            assert!(
                doc.replace("\r\n", "\n").split("\n\n").any(|paragraph| {
                    let words = tokens(paragraph);
                    rule.iter().all(|word| words.contains(*word))
                }),
                "{path} missing unsupported verdict and gap fields together"
            );
        }
    }
    assert!(guides.is_empty(), "missing authoring guides: {guides:?}");
}
