use super::*;
use std::{fs, path::PathBuf};

#[test]
fn tie_uses_false_branch_and_missing_input_skips() {
    let target:Allocation=serde_json::from_value(json!({
        "when":{"left":{"field":"return","symbol":"A"},"compare":"gt","right":{"field":"return","symbol":"B"}},
        "weights_if_true":{"B":1},"weights_if_false":{"A":1}
    })).unwrap();
    for (second, expected) in [(Some(1.0), Some("A")), (Some(0.9), Some("B")), (None, None)] {
        let answer = target
            .resolve(
                &|_, s| {
                    Ok(Observation {
                        value: if s == Some("A") { Some(1.0) } else { second },
                        evidence: Value::Null,
                    })
                },
                &mut vec![],
            )
            .unwrap();
        assert_eq!(
            answer.and_then(|w| w.keys().next().map(String::as_str)),
            expected
        );
    }
}

// Read only the adjusted close columns during calculation. The independent
// reference is deliberately opened after all decisions have been produced.
#[test]
#[ignore = "requires CONFIG, a directory of daily CSVs and a separate reference"]
fn monthly_decision_comparison() {
    let env = |name| PathBuf::from(std::env::var_os(name).expect(name));
    let raw = fs::read(env("LO2CIN4BT_CONFIG")).unwrap();
    let compiled = crate::strategy_compiler::compile(&raw, crate::strategy_compiler::AdmissionIntent::NewRun).unwrap();
    let request: EngineRequestV2 =
        serde_json::from_value(compiled["engine_request"].clone()).unwrap();
    let window = window_contract(&request).unwrap();
    let config: Value = serde_json::from_slice(&raw).unwrap();
    let dates = &config["data"]["evaluation_window"];
    let start = dates["score_start"].as_str().unwrap();
    let end = dates["score_end"].as_str().unwrap();
    let symbols = &request.data_requirements.symbols;
    let calendars =
        crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements).unwrap();
    let mut series = Vec::new();
    let mut opens = BTreeMap::new();
    let mut closes = BTreeMap::new();
    for symbol in symbols {
        assert!(symbol.chars().all(|c| c.is_ascii_alphanumeric()));
        let csv =
            fs::read_to_string(env("LO2CIN4BT_MARKET_DIR").join(format!("{symbol}.csv"))).unwrap();
        let mut rows = csv.lines().filter(|r| !r.trim().is_empty());
        let header: Vec<_> = rows.next().unwrap().split(',').collect();
        let index = |name| header.iter().position(|h| *h == name).unwrap();
        let (idx, raw_open, raw_close) = (index("Adj Close"), index("Open"), index("Close"));
        let mut open_data = BTreeMap::new();
        let mut data = BTreeMap::new();
        for line in rows {
            let fields: Vec<_> = line.split(',').collect();
            if fields[0] >= start && fields[0] <= end {
                let v = fields[idx].parse::<f64>().unwrap();
                assert!(v.is_finite() && v > 0.0);
                let op = fields[raw_open].parse::<f64>().unwrap() * v
                    / fields[raw_close].parse::<f64>().unwrap();
                assert!(op.is_finite() && op > 0.0);
                open_data.insert(fields[0].to_owned(), op);
                assert!(data.insert(fields[0].to_string(), v).is_none());
            }
        }
        opens.insert(symbol.clone(), open_data.into_values().collect::<Vec<_>>());
        closes.insert(symbol.clone(), data.values().copied().collect::<Vec<_>>());
        series.push(data);
    }
    let labels: Vec<_> = series[0].keys().cloned().collect();
    assert_eq!(labels.first().unwrap(), start);
    assert_eq!(labels.last().unwrap(), end);
    calendars[0].check_session_sequence(&labels).unwrap();
    assert!(series.iter().all(|s| s.keys().eq(labels.iter())));
    let close: Vec<_> = labels
        .iter()
        .flat_map(|d| series.iter().map(move |s| s[d]))
        .collect();
    let fields = crate::daily_rank::compute_feature_fields_with_dates_calendars_and_market_fields(
        &close,
        &BTreeMap::new(),
        &labels,
        labels.len(),
        symbols.len(),
        &feature_specs(&request).unwrap(),
        Some(&calendars),
    )
    .unwrap();
    let op = request.strategy.decision_plan.rebalance["trigger"]["op"]
        .as_str()
        .unwrap();
    let flags = request_schedule(&request, &labels, op).unwrap();
    let mut generated = vec![];
    let mut actions: Vec<[Vec<crate::timeline::TimelineActionInput>; 2]> =
        (0..labels.len()).map(|_| [vec![], vec![]]).collect();
    let action = |w: &BTreeMap<String, Value>| crate::timeline::TimelineActionInput {
        action: "set_target_weights".into(),
        target_weights: w
            .iter()
            .map(|(k, v)| (k.clone(), v.as_f64().unwrap()))
            .collect(),
        reason: None,
    };
    let baseline = &window.rule.restore.as_ref().unwrap().weights;
    actions[0][0].push(action(baseline));
    for (d, _) in flags.iter().enumerate().filter(|(_, flag)| **flag) {
        let Some(entry) = labels.get(d + window.entry_offset) else {
            continue;
        };
        let exit = month_end(&calendars[0], &labels[d]).unwrap();
        if entry > &exit {
            continue;
        }
        let mut inputs = vec![];
        let weights = window
            .rule
            .target
            .resolve(
                &|field, symbol| {
                    let col = symbols
                        .iter()
                        .position(|s| Some(s.as_str()) == symbol)
                        .unwrap();
                    Ok(Observation {
                        value: fields[field]
                            .as_slice()
                            .get(d * symbols.len() + col)
                            .copied(),
                        evidence: Value::Null,
                    })
                },
                &mut inputs,
            )
            .unwrap();
        if let Some(w) = weights {
            actions[d + window.entry_offset][0].push(action(w));
            if let Ok(i) = labels.binary_search(&exit) {
                actions[i][1].push(action(baseline));
            }
            let asset = w.iter().find(|(_, v)| v.as_f64() == Some(1.0)).unwrap().0;
            generated.push(json!({"signal":labels[d],"entry":entry,"exit":exit,"asset":asset}));
        }
    }
    // Diagnostic only. This uses the native weight ledger, not the executable
    // cash account. Never certify a desktop run from the diagnostic results.
    let diagnostic = std::env::var_os("LO2CIN4BT_WEIGHT_DIAGNOSTIC").map(|path| {
        let config = crate::engine_runtime::timeline_accounting_config(&request).unwrap();
        let output = PathBuf::from(&path).with_extension("artifacts");
        fs::create_dir(&output).unwrap();
        let mut batch = crate::signal_timeline::ScheduledBatch::new(
            config, 1, false, None, output.to_str(), "weight_research",
        ).unwrap();
        batch.append(crate::signal_timeline::ScheduledCandidate {
            assets: symbols.clone(), actions, anchor: opening_anchor(&request, &labels).unwrap(),
            id: request.strategy.strategy_id.clone(), parameters: Default::default(), audit: vec![],
        }, &labels, &opens, &closes, &|| false, &|_, _| {}).unwrap();
        let answer: crate::signal_timeline::SingleAssetSignalBatchSummary =
            serde_json::from_value(batch.finish(&|| false, &|_, _| {}).unwrap()).unwrap();
        let row = &answer.results[0];
        eprintln!(
            "weight ledger equity={} CAGR={} Sharpe={} MDD={}",
            row.final_equity, row.cagr, row.sharpe, row.max_drawdown
        );
        use std::io::Write;
        fs::File::create_new(path)
            .unwrap()
            .write_all(&serde_json::to_vec(&answer).unwrap())
            .unwrap();
        assert!(answer.artifact_bundle.is_some());
        row.final_equity
    });
    let reference: Value =
        serde_json::from_slice(&fs::read(env("LO2CIN4BT_REFERENCE")).unwrap()).unwrap();
    let expected = reference["signals"].as_array().unwrap();
    assert!(!expected.is_empty());
    eprintln!(
        "sessions={} generated={} reference={}",
        labels.len(),
        generated.len(),
        expected.len()
    );
    for (i, (a, b)) in generated.iter().zip(expected).enumerate() {
        for key in ["signal", "entry", "exit", "asset"] {
            assert_eq!(a[key], b[key], "first mismatch at {i} {key}: {a} vs {b}");
        }
    }
    assert_eq!(generated.len(), expected.len());
    if let Some(equity) = diagnostic {
        let gold = reference["final_equity"].as_f64().unwrap();
        eprintln!("final equity delta={}", equity - gold);
        assert_eq!(equity, gold);
    }
}
