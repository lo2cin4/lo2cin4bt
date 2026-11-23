use lo2cin4bt_core::{cash_quantity, cash_execution_matcher};

use cash_quantity::cash_event_sink::{CanonicalContext, CashEventSink, RetentionMode, SinkOutcome};
use cash_execution_matcher::{DeterministicExecutionCost, EventKey, ExecutionMatcher, MatchingEvent, PriorCompletedCapacity, ReferenceQuote, ExplicitOrderIntent, TimeInForce};
use cash_quantity::{CashQuantityReducer, EventEnvelope, ReducerConfig, ReducerError, ReducerEvent, ReducerIdentity, ScaleSpec, Side};
use cash_quantity::cash_event_sink;
use tempfile::tempdir;

fn identity() -> ReducerIdentity { ReducerIdentity { execution_id: "f6-review-exec".into(), candidate_id: "f6-review-candidate".into(), account_id: "f6-review-account".into(), strategy_id: "f6-review-strategy".into(), base_currency: "USD".into(), instrument: "TEST".into() } }
fn config() -> ReducerConfig { ReducerConfig { scales: ScaleSpec { money_scale: 2, price_scale: 2, quantity_scale: 0, money_increment: 1, price_increment: 1, quantity_increment: 1 }, initial_cash: 1_000_000, identity: identity() } }
fn key(time: i64, sequence: u64) -> EventKey { EventKey { effective_time: time, sequence } }
fn matching(i: u64) -> MatchingEvent { MatchingEvent { event_id: format!("match-{i}"), key: key((i * 3) as i64 + 3, 1), raw_price: 10_000, capacity: Some(PriorCompletedCapacity { quantity: 1, completed_at: key((i * 3) as i64 + 2, 1), source_id: format!("source-{i}"), identity: identity() }), identity: identity() } }
fn intent(i: u64) -> ExplicitOrderIntent { ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,  event_id: format!("accept-{i}"), order_id: format!("order-{i}"), side: Side::Buy, quantity: 1, submitted_at: key((i * 3) as i64 + 1, 1), activation: key((i * 3) as i64 + 2, 1), reference: ReferenceQuote { price: 10_000, available_at: key((i * 3) as i64 + 1, 1), identity: identity() }, time_in_force: TimeInForce::IocMarket } }
fn sink(path: &std::path::Path) -> CashEventSink { CashEventSink::open(path, RetentionMode::Summary).unwrap() }
fn reducer_event(id: &str, sequence: u64) -> ReducerEvent { ReducerEvent::AcceptedOrder { cash_budget_limit_atoms: None, order_metadata: None,  envelope: EventEnvelope { event_id: id.into(), effective_time: sequence as i64, sequence, identity: identity() }, order_id: format!("order-{id}"), side: Side::Buy, requested_quantity: 1 } }
fn fill_event(id: &str, fill_id: &str, sequence: u64) -> ReducerEvent { ReducerEvent::Fill { envelope: EventEnvelope { event_id: id.into(), effective_time: sequence as i64, sequence, identity: identity() }, fill_id: fill_id.into(), order_id: "order-accepted".into(), quantity: 1, price: 10_000, fee: 1 } }
fn financial_event(id: &str, sequence: u64) -> cash_event_sink::CashFinancialEventV1 { cash_event_sink::CashFinancialEventV1 { corporate_action: None, instrument: None, stock_borrow: None, cash_budget_limit_atoms: None, order_metadata: None,  schema: cash_event_sink::CANONICAL_SCHEMA.into(), scope_key: "scope".into(), domain_key: format!("scope:event:{id}"), event_id: id.into(), effective_time_decimal: sequence.to_string(), sequence_decimal: sequence.to_string(), event_kind: "fill".into(), side: "Buy".into(), quantity_decimal: "1".into(), price_decimal: "10000".into(), fee_decimal: "1".into(), fill_id: Some(format!("fill-{id}")), order_id: None } }

#[test]
fn f6_b1_matcher_terminal_maps_and_matching_ids_are_bounded() {
    let dir = tempdir().unwrap();
    let mut matcher = ExecutionMatcher::new_with_sink(config(), sink(&dir.path().join("events.sqlite"))).unwrap();
    for i in 0..32 { matcher.admit(intent(i)).unwrap(); matcher.activate(matching(i)).unwrap(); }
    assert_eq!(matcher.retention_memory_counts(), (0, 0));
    assert_eq!(matcher.request_cancel("order-0", "late-cancel", key(200, 1)), Err(cash_execution_matcher::MatcherError::TerminalOrder));
}

#[test]
fn f6_b2_sink_failure_poison_rejects_followup_mutation() {
    let dir = tempdir().unwrap();
    let mut reducer = CashQuantityReducer::new_with_sink(config(), sink(&dir.path().join("events.sqlite"))).unwrap();
    reducer.fail_next_sink_append_for_test();
    let first = reducer.apply(reducer_event("accepted", 1));
    assert!(matches!(first, Err(ReducerError::Poisoned(_))));
    let after_failure = reducer.snapshot();
    let second = reducer.apply(ReducerEvent::Mark { envelope: EventEnvelope { event_id: "mark-after-failure".into(), effective_time: 2, sequence: 2, identity: identity() }, price: Some(10_000) });
    assert!(matches!(second, Err(ReducerError::Poisoned(_))));
    assert_eq!(reducer.snapshot(), after_failure);
}

#[test]
fn f6_b3_terminal_tombstone_classifies_late_fill_and_cancel() {
    let dir = tempdir().unwrap();
    let mut reducer = CashQuantityReducer::new_with_sink(config(), sink(&dir.path().join("events.sqlite"))).unwrap();
    reducer.apply(ReducerEvent::AcceptedOrder { cash_budget_limit_atoms: None, order_metadata: None,  envelope: EventEnvelope { event_id: "accepted".into(), effective_time: 1, sequence: 1, identity: identity() }, order_id: "order-accepted".into(), side: Side::Buy, requested_quantity: 1 }).unwrap();
    reducer.apply(fill_event("fill", "fill-1", 2)).unwrap();
    let cancel = ReducerEvent::CancelRequested { envelope: EventEnvelope { event_id: "late-cancel".into(), effective_time: 3, sequence: 3, identity: identity() }, order_id: "order-accepted".into() };
    let late_fill = fill_event("late-fill", "late-fill-id", 4);
    assert_eq!(reducer.apply(cancel), Err(ReducerError::TerminalOrder));
    assert_eq!(reducer.apply(late_fill), Err(ReducerError::TerminalOrder));
}

#[test]
fn f6_b4_digest_binds_model_source_currency_cost_and_reservation_context() {
    let first = CanonicalContext { model_key: "model-a".into(), source_key: "source-a".into(), currency_key: "USD".into(), cost_policy_key: "fee-a".into(), reservation_policy_key: "reserve-a".into(), account_state_key: "account-a".into(), scales_key: "scales-a".into() };
    let second = CanonicalContext { model_key: "model-b".into(), source_key: "source-b".into(), currency_key: "EUR".into(), cost_policy_key: "fee-b".into(), reservation_policy_key: "reserve-b".into(), account_state_key: "account-b".into(), scales_key: "scales-b".into() };
    let a = tempdir().unwrap(); let b = tempdir().unwrap();
    let mut sink_a = CashEventSink::open_with_context(a.path().join("events.sqlite"), RetentionMode::Summary, first).unwrap();
    let mut sink_b = CashEventSink::open_with_context(b.path().join("events.sqlite"), RetentionMode::Summary, second).unwrap();
    sink_a.append(financial_event("same", 1)).unwrap(); sink_b.append(financial_event("same", 1)).unwrap();
    assert_ne!(sink_a.snapshot().ordered_digest, sink_b.snapshot().ordered_digest);
}

#[test]
fn f6_b5_full_mode_streams_committed_canonical_payload_with_cursor() {
    let dir = tempdir().unwrap();
    let mut sink = CashEventSink::open(dir.path().join("events.sqlite"), RetentionMode::Full).unwrap();
    assert_eq!(sink.append(financial_event("streamed", 1)).unwrap(), SinkOutcome::Applied);
    let first = sink.stream_full(0, 1).unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].event_id, "streamed");
    assert!(!first[0].canonical_payload.is_empty());
    assert!(sink.stream_full(first[0].cursor, 1).unwrap().is_empty());
}
