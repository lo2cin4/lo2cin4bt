use lo2cin4bt_core::cash_execution_matcher::*;
use lo2cin4bt_core::engine_runtime::{
    prepare_sealed_perpetual_period, prepare_sealed_perpetual_period_with_policy,
    PerpetualOpenEligibility,
};
use lo2cin4bt_core::perpetual_account::Config;
use lo2cin4bt_core::{EngineRequestV2, MarketDataBundleV3};
use serde_json::Value;
use std::path::PathBuf;

/// Explicit real-source gate, never replaced with synthetic provider responses.
#[test]
#[ignore = "requires an explicit sealed real source, strategy request and caller-owned output"]
fn real_sealed_blocks_run_the_common_perpetual_period_and_replay() {
    let acceptance = PathBuf::from(std::env::var("LO2CIN4BT_ACCOUNT_INPUT_ACCEPTANCE").unwrap());
    let saved: Value = serde_json::from_slice(&std::fs::read(acceptance).unwrap()).unwrap();
    let manifest_path = PathBuf::from(saved["manifest"].as_str().unwrap());
    let manifest: MarketDataBundleV3 =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    let request_path =
        PathBuf::from(std::env::var("LO2CIN4BT_PERPETUAL_STRATEGY_REQUEST").unwrap());
    let request: EngineRequestV2 =
        serde_json::from_slice(&std::fs::read(request_path).unwrap()).unwrap();
    let cfg_path = PathBuf::from(std::env::var("LO2CIN4BT_PERPETUAL_ACCOUNT_CONFIG").unwrap());
    let cfg: Config = serde_json::from_slice(&std::fs::read(cfg_path).unwrap()).unwrap();
    assert!(
        prepare_sealed_perpetual_period(
            &request,
            &manifest,
            manifest_path.parent().unwrap().to_str().unwrap(),
            cfg.clone()
        )
        .is_err(),
        "real 24x7 publication must not silently reinterpret an exact next bar request"
    );
    let prepared = prepare_sealed_perpetual_period_with_policy(
        &request,
        &manifest,
        manifest_path.parent().unwrap().to_str().unwrap(),
        cfg.clone(),
        PerpetualOpenEligibility::FirstStrictlyLaterOpen,
    )
    .unwrap();
    assert!(prepared.execution_frame_count() > 0);
    assert_eq!(prepared.sealed_bundle_hash(), manifest.seal.content_hash);
    assert!(prepared.delayed_open_decision_count() > 0);
    let timing = serde_json::json!({"open_eligibility":prepared.open_eligibility(),
        "delayed_open_decisions":prepared.delayed_open_decision_count(),
        "terminal_decisions":prepared.terminal_decision_count(),
        "execution_frames":prepared.execution_frame_count(),
        "scope":"explicit component timing assumption; not a public CONFIG result"});
    let root = PathBuf::from(std::env::var("LO2CIN4BT_SEALED_PERIOD_OUTPUT").unwrap());
    assert!(
        !root.exists(),
        "real-source gate requires a fresh caller-owned output"
    );
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(
        root.join("timing.json"),
        serde_json::to_vec_pretty(&timing).unwrap(),
    )
    .unwrap();
    let journal = root.join("period.sqlite");
    let binding = prepared.source_binding_hash().to_owned();
    let cost = DeterministicExecutionCost::zero();
    let mut matcher =
        ExecutionMatcher::create_perpetual_journal(&journal, cfg.clone(), cost.clone(), &binding)
            .unwrap();
    let result = prepared.execute(&mut matcher).unwrap();
    let replay = validate_perpetual_result_receipt(
        &journal,
        cfg,
        cost,
        &binding,
        &request.request_hash,
        &result.receipt,
    )
    .unwrap();
    assert_eq!(replay, matcher.perpetual_snapshot().unwrap());
    std::fs::write(root.join("admissions.txt"), format!("{:#?}", result.admissions)).unwrap();
    std::fs::write(root.join("receipt.json"), serde_json::to_vec_pretty(&result.receipt).unwrap()).unwrap();
    let fills = result.activations.iter().map(|event| event.fills.len()).sum::<usize>();
    let expect_fills = std::env::var("LO2CIN4BT_EXPECT_REAL_FILLS").unwrap_or_else(|_| "yes".into());
    match expect_fills.as_str() {
        "yes" => assert!(fills > 0, "positive acceptance requires actual fills"),
        "no" => assert_eq!(fills, 0, "no-crossing source period must not invent trades"),
        _ => panic!("explicit expected fill policy must be yes or no"),
    }
    std::fs::write(root.join("execution-counts.json"), serde_json::to_vec_pretty(&serde_json::json!({
        "actual_fills":fills, "account_inputs":result.processed_account_inputs,
        "held_same_target":result.held_same_target.iter().filter(|value| **value).count(),
        "expected_fills":expect_fills
    })).unwrap()).unwrap();
}
