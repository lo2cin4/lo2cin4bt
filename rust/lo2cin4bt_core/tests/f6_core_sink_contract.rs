use lo2cin4bt_core::cash_quantity;

use cash_quantity::{ApplyOutcome, CashQuantityReducer, EventEnvelope, ReducerConfig, ReducerEvent, ReducerIdentity, ScaleSpec, Side};
use cash_quantity::cash_event_sink::{CashEventSink, CashFinancialEventV1, RetentionMode, SinkOutcome};
use tempfile::tempdir;

fn event(id: &str, sequence: u64) -> CashFinancialEventV1 {
    CashFinancialEventV1 { corporate_action: None, instrument: None, stock_borrow: None, idle_cash_interest: None, cash_budget_limit_atoms: None, order_metadata: None,  schema: "cash_financial_event.v1".into(), scope_key: "exec-1/account-1".into(), domain_key: format!("exec-1/account-1/event:{id}"), event_id: id.into(), effective_time_decimal: sequence.to_string(), sequence_decimal: sequence.to_string(), event_kind: "fill".into(), side: "buy".into(), quantity_decimal: "10".into(), price_decimal: "10000".into(), fee_decimal: "11".into(), fill_id: Some(format!("fill-{id}")), order_id: None }
}

fn config() -> ReducerConfig {
    ReducerConfig { scales: ScaleSpec { money_scale: 2, price_scale: 2, quantity_scale: 0, money_increment: 1, price_increment: 1, quantity_increment: 1 }, initial_cash: 1_000_000, identity: ReducerIdentity { execution_id: "exec-1".into(), candidate_id: "candidate-1".into(), account_id: "account-1".into(), strategy_id: "strategy-1".into(), base_currency: "USD".into(), instrument: "BTC-USD".into() } }
}

fn envelope(id: &str, sequence: u64) -> EventEnvelope { EventEnvelope { event_id: id.into(), effective_time: sequence as i64, sequence, identity: config().identity } }
fn accepted(id: &str, order_id: &str, sequence: u64, side: Side) -> ReducerEvent { ReducerEvent::AcceptedOrder { cash_budget_limit_atoms: None, order_metadata: None,  envelope: envelope(id, sequence), order_id: order_id.into(), side, requested_quantity: 1 } }
fn fill(id: &str, fill_id: &str, order_id: &str, sequence: u64) -> ReducerEvent { ReducerEvent::Fill { envelope: envelope(id, sequence), fill_id: fill_id.into(), order_id: order_id.into(), quantity: 1, price: 10_000, fee: 1 } }

#[test]
fn f6_summary_and_full_share_ordered_digest_and_counts() {
    let summary_dir = tempdir().unwrap();
    let full_dir = tempdir().unwrap();
    let mut summary = CashEventSink::open(summary_dir.path().join("events.sqlite"), RetentionMode::Summary).unwrap();
    let mut full = CashEventSink::open(full_dir.path().join("events.sqlite"), RetentionMode::Full).unwrap();
    for sequence in 1..=2 { summary.append(event(&format!("e{sequence}"), sequence)).unwrap(); full.append(event(&format!("e{sequence}"), sequence)).unwrap(); }
    let summary_snapshot = summary.snapshot();
    let full_snapshot = full.snapshot();
    assert_eq!(summary_snapshot.count, full_snapshot.count);
    assert_eq!(summary_snapshot.ordered_digest, full_snapshot.ordered_digest);
    assert_eq!(summary_snapshot.detail_rows, 0);
    assert_eq!(full_snapshot.detail_rows, 2);
}

#[test]
fn f6_checkpoint_preserves_canonical_rows_before_reopen() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("events.sqlite");
    let mut sink = CashEventSink::open(&path, RetentionMode::Full).unwrap();
    sink.append(event("checkpoint", 1)).unwrap();
    let digest = sink.snapshot().ordered_digest;
    let rows = sink.stream_full(0, 8).unwrap();
    sink.checkpoint().unwrap();
    assert_eq!(sink.snapshot().ordered_digest, digest);
    let conn = rusqlite::Connection::open(&path).unwrap();
    let journal: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0)).unwrap();
    assert_eq!(journal, "wal");
    drop(conn);
    drop(sink);
    assert!(!path.with_file_name("events.sqlite-wal").exists());
    let reopened = CashEventSink::open(&path, RetentionMode::Full).unwrap();
    let readback = reopened.stream_full(0, 8).unwrap();
    assert_eq!(readback.len(), rows.len());
    assert_eq!(readback[0].canonical_payload, rows[0].canonical_payload);
}

#[test]
fn f6_same_id_same_digest_is_duplicate_noop_and_conflict_is_error() {
    let dir = tempdir().unwrap();
    let mut sink = CashEventSink::open(dir.path().join("events.sqlite"), RetentionMode::Summary).unwrap();
    assert_eq!(sink.append(event("e1", 1)).unwrap(), SinkOutcome::Applied);
    assert_eq!(sink.append(event("e1", 1)).unwrap(), SinkOutcome::DuplicateNoop);
    let mut conflict = event("e1", 1); conflict.quantity_decimal = "11".into();
    assert!(sink.append(conflict).is_err());
    assert_eq!(sink.persistent_rows().unwrap(), 2);
}

#[test]
fn f6_bounded_reducer_uses_sink_for_ids_and_terminal_state() {
    let dir = tempdir().unwrap();
    let sink = CashEventSink::open(dir.path().join("events.sqlite"), RetentionMode::Summary).unwrap();
    let mut reducer = CashQuantityReducer::new_with_sink(config(), sink).unwrap();
    for cycle in 0..32u64 {
        let base = cycle * 4 + 1;
        reducer.apply(accepted(&format!("accepted-buy-{cycle}"), &format!("buy-{cycle}"), base, Side::Buy)).unwrap();
        reducer.apply(fill(&format!("fill-buy-{cycle}"), &format!("buy-fill-{cycle}"), &format!("buy-{cycle}"), base + 1)).unwrap();
        reducer.apply(accepted(&format!("accepted-sell-{cycle}"), &format!("sell-{cycle}"), base + 2, Side::Sell)).unwrap();
        assert_eq!(reducer.apply(fill(&format!("fill-sell-{cycle}"), &format!("sell-fill-{cycle}"), &format!("sell-{cycle}"), base + 3)).unwrap(), ApplyOutcome::Applied);
        let (events, seen_events, seen_fills, active_orders, closed_cycles) = reducer.retention_memory_counts();
        assert_eq!((events, seen_events, seen_fills, active_orders), (0, 0, 0, 0));
        assert_eq!(closed_cycles, cycle + 1);
    }
    let snapshot = reducer.sink_snapshot().unwrap();
    assert_eq!(snapshot.count, 128);
    assert!(!snapshot.ordered_digest.is_empty());
    assert!(reducer.events().is_empty());
    assert!(reducer.position().closed_cycles.is_empty());
}
