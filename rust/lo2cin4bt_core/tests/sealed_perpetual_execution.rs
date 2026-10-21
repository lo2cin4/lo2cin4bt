use lo2cin4bt_core::perpetual_execution_contract::{
    prepare_sealed_perpetual_execution, validate_perpetual_execution_receipt,
    PerpetualExecutionSpec,
};
use lo2cin4bt_core::{EngineRequestV2, MarketDataBundleV3};
use serde_json::Value;
use std::path::PathBuf;

#[test]
#[ignore = "requires explicit real sealed source, original request, model and fresh output"]
fn real_original_blocks_execute_the_declared_fee_slippage_and_account_model() {
    let acceptance = PathBuf::from(std::env::var("LO2CIN4BT_ACCOUNT_INPUT_ACCEPTANCE").unwrap());
    let saved: Value = serde_json::from_slice(&std::fs::read(acceptance).unwrap()).unwrap();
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
    assert!(spec.cost.fee.notional_bps > 0 && spec.cost.slippage.bps > 0);
    let prepared = prepare_sealed_perpetual_execution(
        &request,
        &manifest,
        manifest_path.parent().unwrap().to_str().unwrap(),
        &spec,
    )
    .unwrap();
    let binding = prepared.source_binding_hash().to_owned();
    let model = prepared.execution_contract_hash().to_owned();
    let root = PathBuf::from(std::env::var("LO2CIN4BT_SEALED_PERIOD_OUTPUT").unwrap());
    assert!(!root.exists());
    std::fs::create_dir_all(&root).unwrap();
    let journal = root.join("period.sqlite");
    let receipt = prepared.execute(&journal).unwrap();
    assert!(receipt.actual_fills > 0);
    assert_eq!(receipt.execution_contract_sha256, model);
    let replay =
        validate_perpetual_execution_receipt(&journal, &request, &spec, &binding, &receipt)
            .unwrap();
    assert!(
        replay.account.fees > 0,
        "configured transaction fees must actually be charged"
    );
    let db = rusqlite::Connection::open_with_flags(&journal, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut statement = db.prepare("SELECT command,record FROM execution_journal_rows ORDER BY cursor").unwrap();
    let rows = statement.query_map([], |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?))).unwrap();
    let (mut buys, mut sells) = (0, 0);
    for row in rows {
        let (command, record) = row.unwrap();
        let command: Value = serde_json::from_slice(&command).unwrap();
        let record: Value = serde_json::from_slice(&record).unwrap();
        let Some(raw) = command.pointer("/Activate/event/raw_price").and_then(Value::as_i64) else { continue; };
        let fills = record.pointer("/outcome/Activation/fills").unwrap().as_array().unwrap();
        for fill in fills {
            let order = fill["order_id"].as_str().unwrap();
            let price = fill["price"].as_i64().unwrap();
            match record["after"]["changed_orders"][order]["side"].as_str().unwrap() {
                "Buy" => { assert!(price > raw); buys += 1; },
                "Sell" => { assert!(price < raw); sells += 1; },
                other => panic!("unknown executed side {other}"),
            }
        }
    }
    assert!(buys > 0 && sells > 0, "real-source cost gate must exercise slippage on both sides");
    let mut wrong_cost = spec.clone();
    wrong_cost.cost.fee.notional_bps += 1;
    assert!(validate_perpetual_execution_receipt(
        &journal,
        &request,
        &wrong_cost,
        &binding,
        &receipt
    )
    .is_err());
    let mut wrong_timing = spec.clone();
    wrong_timing.open_eligibility =
        serde_json::from_value(serde_json::json!("exact_next_bar")).unwrap();
    assert!(validate_perpetual_execution_receipt(
        &journal,
        &request,
        &wrong_timing,
        &binding,
        &receipt
    )
    .is_err());
    let mut relabeled = receipt.clone();
    relabeled.execution_contract_sha256 = wrong_timing
        .validate_for_request(&request)
        .unwrap()
        .contract_hash()
        .to_owned();
    assert!(
        validate_perpetual_execution_receipt(
            &journal,
            &request,
            &wrong_timing,
            &binding,
            &relabeled
        )
        .is_err(),
        "changing the model label cannot change the model already bound in the durable journal"
    );
    let mut altered = receipt.clone();
    altered.account_receipt.financial_snapshot["wallet"] = serde_json::json!("0");
    assert!(
        validate_perpetual_execution_receipt(&journal, &request, &spec, &binding, &altered)
            .is_err()
    );
    std::fs::write(
        root.join("execution-receipt.json"),
        serde_json::to_vec_pretty(&receipt).unwrap(),
    )
    .unwrap();
}
