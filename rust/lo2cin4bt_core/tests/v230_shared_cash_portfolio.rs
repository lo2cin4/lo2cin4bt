use lo2cin4bt_core::{cash_execution_matcher::*, cash_quantity::*, cash_wallet::CashWallet};
use std::sync::{Arc, Mutex};
fn config(symbol: &str) -> ReducerConfig {
    ReducerConfig {
        scales: ScaleSpec {
            money_scale: 2,
            price_scale: 2,
            quantity_scale: 0,
            money_increment: 1,
            price_increment: 1,
            quantity_increment: 1,
        },
        initial_cash: 100_000,
        identity: ReducerIdentity {
            execution_id: "e".into(),
            candidate_id: "c".into(),
            account_id: "a".into(),
            strategy_id: "s".into(),
            base_currency: "USD".into(),
            instrument: symbol.into(),
        },
    }
}
fn key(time: i64) -> EventKey {
    EventKey {
        effective_time: time,
        sequence: 1,
    }
}
fn intent(c: &ReducerConfig, id: &str, side: Side, qty: i64, time: i64) -> ExplicitOrderIntent {
    ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
        event_id: format!("{id}-submit"),
        order_id: id.into(),
        side,
        quantity: qty,
        submitted_at: key(time),
        activation: key(time + 1),
        reference: ReferenceQuote {
            price: 10_000,
            available_at: key(time - 1),
            identity: c.identity.clone(),
        },
        time_in_force: TimeInForce::IocMarket,
    }
}
fn fill(m: &mut ExecutionMatcher, c: &ReducerConfig, id: &str, time: i64) {
    m.activate(MatchingEvent {
        event_id: id.into(),
        key: key(time),
        raw_price: 10_000,
        capacity: Some(PriorCompletedCapacity {
            quantity: 100,
            completed_at: key(time - 1),
            source_id: format!("{id}-prior"),
            identity: c.identity.clone(),
        }),
        identity: c.identity.clone(),
    })
    .unwrap();
}
#[test]
fn two_assets_one_cash_reservation_cancel_sell_funds_buy() {
    let a = config("A");
    let b = config("B");
    let wallet = CashWallet::new(a.initial_cash, "USD".into(), &a.scales).unwrap();
    let temp = tempfile::tempdir().unwrap();
    let sink_path = temp.path().join("events.sqlite3");
    let sink = Arc::new(Mutex::new(
        cash_event_sink::CashEventSink::open(&sink_path, cash_event_sink::RetentionMode::Full)
            .unwrap(),
    ));
    let mut ma = ExecutionMatcher::new(a.clone()).unwrap();
    let mut mb = ExecutionMatcher::new(b.clone()).unwrap();
    ma.attach_shared_account(wallet.clone(), Some(sink.clone()))
        .unwrap();
    mb.attach_shared_account(wallet.clone(), Some(sink.clone()))
        .unwrap();
    ma.admit(intent(&a, "a-first", Side::Buy, 6, 2)).unwrap();
    assert_eq!(
        mb.admit(intent(&b, "b-blocked", Side::Buy, 5, 2)),
        Err(MatcherError::InsufficientAvailableCash)
    );
    ma.request_cancel("a-first", "cancel", key(3)).unwrap();
    ma.acknowledge_cancel("a-first", "ack", key(4)).unwrap();
    assert_eq!(wallet.reserved().unwrap(), 0);
    mb.admit(intent(&b, "b-first", Side::Buy, 10, 5)).unwrap();
    fill(&mut mb, &b, "b-fill", 7);
    assert_eq!(wallet.cash(), 0);
    assert_eq!(ma.snapshot().unwrap().reducer.cash, 0);
    assert!(matches!(
        ma.snapshot().unwrap().reducer.valuation,
        ValuationSnapshot::Unavailable { .. }
    ));
    mb.apply_mark("b-known", key(7), Some(10_000)).unwrap();
    assert_eq!(wallet.equity().unwrap(), 100_000);
    mb.admit(intent(&b, "b-sell", Side::Sell, 6, 8)).unwrap();
    fill(&mut mb, &b, "b-sell-fill", 10);
    ma.admit(intent(&a, "a-buy", Side::Buy, 6, 11)).unwrap();
    fill(&mut ma, &a, "a-fill", 13);
    assert_eq!(wallet.cash(), 0);
    assert_eq!(ma.snapshot().unwrap().reducer.position.quantity, 6);
    assert_eq!(mb.snapshot().unwrap().reducer.position.quantity, 4);
    assert_eq!(wallet.reserved().unwrap(), 0);
    ma.apply_mark("a-known", key(14), Some(10_000)).unwrap();
    assert_eq!(wallet.equity().unwrap(), 100_000);
    let guard = sink.lock().unwrap();
    let events = guard.stream_full(0, 1024).unwrap();
    let values = events
        .iter()
        .map(|event| serde_json::from_slice::<serde_json::Value>(&event.canonical_payload).unwrap())
        .collect::<Vec<_>>();
    assert!(values.windows(2).all(|pair| pair[0]["sequence_decimal"]
        .as_str()
        .unwrap()
        .parse::<u64>()
        .unwrap()
        < pair[1]["sequence_decimal"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()));
    assert!(values.iter().any(|event| event["instrument"] == "A"));
    assert!(values.iter().any(|event| event["instrument"] == "B"));
    let output = std::env::var("LO2CIN4BT_P3_FIXTURE_OUTPUT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| temp.path().join("projection"));
    std::fs::create_dir(&output).unwrap();
    let projection =
        lo2cin4bt_core::cash_financial_artifact_writer::write_cash_execution_projection(
            &guard,
            &output,
            "c",
            "c",
            "numeric-source-fixture",
            &guard.snapshot().ordered_digest,
            None,
            false,
        )
        .unwrap();
    assert_eq!(projection["trade_summary"]["open_count"], 2);
    drop(guard);
    let mut positions = serde_json::Map::new();
    for (symbol, matcher) in [("A", &ma), ("B", &mb)] {
        let state = matcher.snapshot().unwrap().reducer;
        let ValuationSnapshot::Available {
            market_value,
            unrealized,
            ..
        } = state.valuation
        else {
            panic!("fixture mark missing")
        };
        positions.insert(symbol.into(),serde_json::json!({"price_scale":"2","quantity_scale":"0","money_scale":"2","quantity_atoms":state.position.quantity.to_string(),"basis_atoms":state.position.gross_basis.to_string(),"entry_fee_pool_atoms":state.position.entry_fee_pool.to_string(),"realized_pnl_atoms":state.position.realized.to_string(),"market_value_atoms":market_value.to_string(),"unrealized_atoms":unrealized.to_string(),"receivable_atoms":state.corporate_action_receivable_atoms.to_string(),"mark_price_atoms":"10000","source_row_id":format!("fixture-{symbol}-quote"),"cycle_id":state.position.cycle_id.map(|id|id.to_string())}));
    }
    let row = serde_json::json!({"stable_mark_event_id":"a-known","source_row_id":"fixture-A-quote","source_identity":"numeric-source-fixture","currency_source_identity":"numeric-USD-fixture","event_time_ns":"14","available_time_ns":"14","sequence_decimal":"14","price_basis":"raw_tradable","corporate_action_status":"none","account_scope":"shared_candidate_wallet","currency":"USD","cash_atoms":wallet.cash().to_string(),"receivable_atoms":wallet.receivable().unwrap().to_string(),"market_value_atoms":"100000","nav_atoms":wallet.equity().unwrap().to_string(),"positions_json":serde_json::to_string(&positions).unwrap(),"mark_price_atoms":null,"position_quantity_atoms":null,"position_basis_atoms":null,"entry_fee_pool_atoms":null,"price_scale":null});
    let series_row = lo2cin4bt_core::cash_financial_artifact_writer::CashValuationSeriesRow {
        positions: Some(serde_json::Value::Object(positions.clone())),
        stable_mark_event_id: "a-known".into(),
        source_row_id: "fixture-A-quote".into(),
        source_identity: "numeric-source-fixture".into(),
        event_time_ns: "14".into(),
        available_time_ns: "14".into(),
        sequence_decimal: ma
            .snapshot()
            .unwrap()
            .reducer
            .last_sequence
            .unwrap()
            .to_string(),
        mark_price_atoms: "10000".into(),
        cash_atoms: wallet.cash().to_string(),
        position_quantity_atoms: ma.snapshot().unwrap().reducer.position.quantity.to_string(),
        position_basis_atoms: ma
            .snapshot()
            .unwrap()
            .reducer
            .position
            .gross_basis
            .to_string(),
        entry_fee_pool_atoms: "0".into(),
        market_value_atoms: "100000".into(),
        receivable_atoms: wallet.receivable().unwrap().to_string(),
        unrealized_atoms: "0".into(),
        nav_atoms: wallet.equity().unwrap().to_string(),
        currency: "USD".into(),
        currency_source_identity: "numeric-USD-fixture".into(),
        price_scale: "2".into(),
        price_basis: "raw_tradable".into(),
        corporate_action_status: "none".into(),
    };
    let series = lo2cin4bt_core::cash_financial_artifact_writer::write_cash_valuation_series(
        &output,
        "c",
        "c",
        "e",
        "numeric-fixture-request",
        "numeric-source-fixture",
        "numeric-source-fixture",
        "sealed_raw_common_close_shared_wallet_r1",
        true,
        1,
        &[series_row],
    )
    .unwrap();
    let valuation = serde_json::json!({"schema_version":"cash_valuation_result.v1","result_type":"cash_valuation","candidate_id":"c","request_id":"e","request_hash":"numeric-fixture-request","source_bundle_id":"numeric-source-fixture","source_content_hash":"numeric-source-fixture","currency":"USD","valuation_model_id":"sealed_raw_common_close_shared_wallet_r1","nav_status":"available","series_complete":true,"expected_mark_count":"1","observed_mark_count":"1","window_start":"1970-01-01","window_end":"1970-01-01","final_nav_atoms":wallet.equity().unwrap().to_string(),"terminal_position_open":true,"terminal_liquidation":false,"performance_claims":false,"total_return_status":"unavailable","unavailable_reason":null,"artifacts":{"valuation_series":{"schema_version":series.schema_version,"path":series.path,"manifest_path":series.manifest_path,"sha256":series.artifact_file_sha256,"manifest_sha256":series.manifest_sha256,"row_count":"1"}}});
    let ledger = serde_json::json!({"schema_version":"cash_ledger_result.v2","result_type":"cash_ledger_only","candidate_id":"c","request_id":"e","request_hash":"numeric-fixture-request","source_bundle_id":"numeric-source-fixture","source_content_hash":"numeric-source-fixture","status":"filled","currency":"USD","account_scope":"shared_candidate_wallet","starting_cash_atoms":"100000","cash_atoms":wallet.cash().to_string(),"nav_atoms":wallet.equity().unwrap().to_string(),"receivable_atoms":wallet.receivable().unwrap().to_string(),"positions":positions,"performance_claims":false,"execution_source_row_id":"fixture-A-quote","destination_row_id":"fixture-A-quote","prior_capacity_source_row_id":"fixture-prior","prior_capacity_source_identity":"numeric-source-fixture","artifacts":{"financial_events":{},"fill_lineage":{},"execution_projection":projection["artifact"]}});
    std::fs::write(output.join("cash-native-fixture.json"),serde_json::to_vec_pretty(&serde_json::json!({"fixture":"numeric native reducer/matcher, no market provider","ledger":ledger,"valuation":valuation,"valuation_row":row,"projection":projection,"global_event_count":events.len()})).unwrap()).unwrap();
}
