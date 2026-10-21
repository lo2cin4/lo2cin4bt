use lo2cin4bt_core::cash_execution_matcher::ExecutionMatcher;
use lo2cin4bt_core::perpetual_execution_contract::{
    prepare_sealed_perpetual_execution, validate_perpetual_execution_receipt,
    PerpetualExecutionReceipt, PerpetualExecutionSpec,
};
use lo2cin4bt_core::{EngineRequestV2, MarketDataBundleV3};
use serde_json::Value;
use std::path::PathBuf;

#[test]
#[ignore = "requires original sealed real data and an existing execution receipt"]
fn complete_source_validation_rejects_forged_diagnostics() {
    let saved: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_ACCOUNT_INPUT_ACCEPTANCE").unwrap()).unwrap(),
    )
    .unwrap();
    let manifest_path = PathBuf::from(saved["manifest"].as_str().unwrap());
    let manifest: MarketDataBundleV3 =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    let request: EngineRequestV2 = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_PERPETUAL_STRATEGY_REQUEST").unwrap()).unwrap(),
    )
    .unwrap();
    let spec: PerpetualExecutionSpec = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_PERPETUAL_EXECUTION_SPEC").unwrap()).unwrap(),
    )
    .unwrap();
    let root = PathBuf::from(std::env::var("LO2CIN4BT_EXISTING_PERIOD_OUTPUT").unwrap());
    let receipt: PerpetualExecutionReceipt =
        serde_json::from_slice(&std::fs::read(root.join("execution-receipt.json")).unwrap())
            .unwrap();
    let started = std::time::Instant::now();
    let coverage = prepare_sealed_perpetual_execution(
        &request,
        &manifest,
        manifest_path.parent().unwrap().to_str().unwrap(),
        &spec,
    )
    .unwrap()
    .prepare_source_validation()
    .unwrap();
    let preparation_ms = started.elapsed().as_millis();
    assert_eq!(
        coverage.expected_receipt(),
        &receipt,
        "memory verification must reproduce the complete durable journal head and account"
    );
    let journal = root.join("period.sqlite");
    let before = std::fs::read(&journal).unwrap();
    let verified = coverage.verify(&journal, &receipt).unwrap();
    assert_eq!(
        verified,
        validate_perpetual_execution_receipt(
            &journal,
            &request,
            &spec,
            &receipt.market_source_binding_sha256,
            &receipt
        )
        .unwrap()
    );
    for field in [
        "execution_frames",
        "account_inputs",
        "terminal_decisions",
        "delayed_open_decisions",
        "held_same_target",
        "actual_fills",
    ] {
        let mut forged = serde_json::to_value(&receipt).unwrap();
        forged[field] = serde_json::json!(forged[field].as_u64().unwrap() + 1);
        let forged: PerpetualExecutionReceipt = serde_json::from_value(forged).unwrap();
        assert!(coverage.verify(&journal, &forged).is_err(), "{field}");
    }
    // A financially valid, correctly bound empty checkpoint is still NOT a
    // complete source period. Even plausible counters and an honest zero wallet
    // delta cannot admit it. The original checkpoint validator correctly permits
    // account checkpoints; the owning source validator must reject this claim.
    let directory = tempfile::tempdir().unwrap();
    let empty_path = directory.path().join("empty.sqlite");
    let empty = ExecutionMatcher::create_perpetual_journal(
        &empty_path,
        spec.account.clone(),
        spec.cost.clone(),
        &receipt.account_receipt.source_binding_sha256,
    )
    .unwrap();
    let mut forged_empty = receipt.clone();
    forged_empty.account_receipt = empty
        .perpetual_result_receipt(&request.request_hash)
        .unwrap();
    drop(empty);
    assert!(validate_perpetual_execution_receipt(
        &empty_path,
        &request,
        &spec,
        &receipt.market_source_binding_sha256,
        &forged_empty
    )
    .is_ok());
    assert!(coverage.verify(&empty_path, &forged_empty).is_err());
    assert!(
        coverage.verify(&empty_path, &receipt).is_err(),
        "wrong durable ledger must be rejected"
    );
    let mut altered = receipt.clone();
    altered.account_receipt.financial_snapshot["wallet"] = serde_json::json!("0");
    assert!(coverage.verify(&journal, &altered).is_err());
    let mut corrupt = manifest.clone();
    corrupt.seal.content_hash = "a".repeat(64);
    assert!(prepare_sealed_perpetual_execution(
        &request,
        &corrupt,
        manifest_path.parent().unwrap().to_str().unwrap(),
        &spec
    )
    .is_err());
    assert_eq!(
        std::fs::read(&journal).unwrap(),
        before,
        "coverage verification must not change results"
    );
    println!(
        "{}",
        serde_json::json!({"source_coverage":"pass",
        "expected_preparation_ms":preparation_ms, "account_inputs":receipt.account_inputs,
        "actual_fills":receipt.actual_fills, "complete_journal_head":receipt.account_receipt.journal_head,
        "read_only":true,"forged_counts_rejected":6,"empty_bound_checkpoint_rejected":true})
    );
}
