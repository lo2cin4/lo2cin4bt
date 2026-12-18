//! General fixed weights schedule over the original cash matcher and reducer.
use super::*;
use std::sync::{Arc, Mutex};
#[path = "cash_portfolio_reporting.rs"]
mod reporting;
#[path = "target_compiler/cash.rs"]
pub(in crate::engine_runtime) mod cash_sources;
use crate::unified_target_intent::ExecutionPhase as Phase;
use crate::cash_wallet::CashWallet;
use crate::execution_policy::tranches::{Book, Fill};

struct PortfolioPolicies<'a> {
    bars: &'a BTreeMap<String,Vec<SourceBar>>,
    tranches: Book,
    splits: crate::execution_policy::Splits,
    consumed: BTreeMap<(String,i64),i64>,
}


pub(in crate::engine_runtime) struct PortfolioEvidenceSnapshot<'a> {
    canceled: &'a dyn Fn() -> bool,
    content_hash: String,
    collectors: BTreeMap<String, CashEvidenceCollector>,
    stock: BTreeMap<String, crate::market_data_kernel::StockBasisRow>,
}

impl<'a> PortfolioEvidenceSnapshot<'a> {
    pub(in crate::engine_runtime) fn new(manifest: &MarketDataBundleV3, symbols: &[String], canceled: &'a dyn Fn() -> bool) -> Self {
        Self {
            canceled,
            content_hash: manifest.seal.content_hash.clone(),
            collectors: symbols.iter().map(|symbol| (symbol.clone(), CashEvidenceCollector {
                target_symbol: symbol.clone(), ..Default::default()
            })).collect(),
            stock: BTreeMap::new(),
        }
    }

    pub(super) fn into_single(
        mut self, content_hash: &str, symbol: &str,
    ) -> Result<(CashEvidenceCollector, BTreeMap<String, crate::market_data_kernel::StockBasisRow>), EngineRuntimeError> {
        if (self.canceled)() { return Err(EngineRuntimeError::Canceled); }
        if self.content_hash != content_hash || self.collectors.len() != 1 {
            return Err(error("single cash captured source identity differs"));
        }
        let collector = self.collectors.remove(symbol)
            .ok_or_else(|| error("single cash captured source identity differs"))?;
        Ok((collector, self.stock))
    }
}
impl MarketDataBundleV3ReplayBatchConsumer for PortfolioEvidenceSnapshot<'_> {
    fn consume_validated_batch(&mut self, spec: &TableSpec, batch: &RecordBatch) -> Result<(), String> {
        if matches!(spec.role.as_str(), "stock_basis_action_evidence_v1" | "stock_basis_action_evidence_v2") {
            crate::market_data_kernel::append_stock_basis_batch(&mut self.stock, batch)?;
        }
        for collector in self.collectors.values_mut() {
            if (self.canceled)() { return Err("runtime_source_preparation_canceled".into()); }
            collector.consume_validated_batch(spec, batch)?;
        }
        Ok(())
    }
}

struct PortfolioReplayObserver<'a> {
    collectors: BTreeMap<String, CashEvidenceCollector>,
    canceled: &'a dyn Fn() -> bool,
    progress: &'a dyn Fn(Value),
    rows: usize,
}

impl MarketDataBundleV3ReplayBatchConsumer for PortfolioReplayObserver<'_> {
    fn checkpoint(&mut self) -> Result<(), String> {
        if (self.canceled)() { Err("runtime_source_preparation_canceled".into()) } else { Ok(()) }
    }
    fn phase_progress(&mut self, phase: &str, state: &str) -> Result<(), String> {
        self.checkpoint()?;
        (self.progress)(json!({"stage":"backtester", "phase":"source_preparation_work",
            "operation_phase":"portfolio_replay",
            "operation":phase, "state":state, "candidate_completed":0, "candidate_total":1}));
        self.checkpoint()
    }
    fn consume_validated_batch(&mut self, spec: &TableSpec, batch: &RecordBatch) -> Result<(), String> {
        self.checkpoint()?;
        for collector in self.collectors.values_mut() {
            if (self.canceled)() { return Err("runtime_source_preparation_canceled".into()); }
            collector.consume_validated_batch(spec, batch)?;
        }
        self.rows = self.rows.checked_add(batch.num_rows()).ok_or("portfolio replay row count overflow")?;
        (self.progress)(json!({"stage":"backtester", "phase":"source_replay",
            "operation_phase":"portfolio_replay",
            "table_id":spec.table_id, "rows_processed":self.rows, "candidate_completed":0, "candidate_total":1}));
        self.checkpoint()
    }
}

fn stock_rank_next_open_timing(fill: &Value) -> bool {
    fill["timing"] == "signal_close_for_next_bar" && fill["price"] == "next_open"
}
fn bind_stock_margin_bar_ordinals(symbol: &str, bars: &mut [SourceBar], rows: &[CashEvidenceRow]) -> Result<(), EngineRuntimeError> {
    let mut parents=BTreeMap::new();
    for row in rows {
        if row.symbol != symbol || parents.insert(row.session_label.as_str(),row).is_some() {
            return Err(error("stock margin source parent ambiguous or instrument differs"));
        }
    }
    for bar in bars {
        let row=parents.get(bar.session_label.as_str()).ok_or_else(|| error("stock margin source parent missing"))?;
        if row.stream_id != bar.stream_id || parse_utc_nanos(&bar.event_timestamp).map_err(error)? != row.event_ns || parse_utc_nanos(&bar.available_timestamp).map_err(error)? != row.available_ns {
            return Err(error("stock margin source parent clock differs"));
        }
        // v2/v3 cash evidence's documented ordinal belongs to this symbol,
        // independently of the union decision-history timeline.
        bar.external_execution_sequence=row.sequence;
        if !cash_row_matches_source_bar(row,bar) { return Err(error("stock margin source parent differs")); }
    }
    Ok(())
}

fn error(message: impl std::fmt::Debug) -> EngineRuntimeError {
    EngineRuntimeError::Accounting(format!("{message:?}"))
}
/// Run-local matchers and the unexported sink have one writer. Keep all legs
/// in the same savepoint, including close orders admitted before valuation.
fn with_cash_basket<T>(
    matchers: &mut BTreeMap<String, ExecutionMatcher>,
    wallet: &CashWallet,
    sink: &Arc<Mutex<CashEventSink>>,
    session: &str,
    execute: impl FnOnce(&mut BTreeMap<String, ExecutionMatcher>) -> Result<T, EngineRuntimeError>,
) -> Result<T, EngineRuntimeError> {
    let checkpoints = matchers.iter().map(|(symbol, matcher)| {
        matcher.cash_basket_checkpoint(wallet, sink, session)
            .map(|before| (symbol.clone(), before)).map_err(error)
    }).collect::<Result<Vec<_>, _>>()?;
    let wallet_before = wallet.cash_checkpoint().map_err(error)?;
    let sink_before = sink.lock().map_err(error)?.begin_basket().map_err(error)?;
    let result = execute(matchers).and_then(|value| {
        sink.lock().map_err(error)?.commit_basket().map_err(error)?;
        Ok(value)
    });
    if result.is_err() {
        for (symbol, before) in checkpoints {
            matchers.get_mut(&symbol).expect("basket instruments are fixed")
                .restore_cash_basket(before, session);
        }
        let wallet_result = wallet.restore_cash_checkpoint(wallet_before);
        let sink_result = sink.lock().map_err(error)?.rollback_basket(sink_before);
        wallet_result.map_err(error)?;
        sink_result.map_err(error)?;
    }
    result
}

fn effective(capability: &Value, symbol: &str) -> Result<Value, EngineRuntimeError> {
    let mut value = capability.clone();
    if let Some(overrides) = capability
        .get("instrument_policies")
        .and_then(Value::as_object)
    {
        if let Some(policy) = overrides.get(symbol).and_then(Value::as_object) {
            for (key, item) in policy {
                value[key] = item.clone();
            }
        }
    }
    value
        .as_object_mut()
        .ok_or_else(|| error("cash capability shape"))?
        .remove("instrument_policies");
    value["settlement_currency_source"]["instrument"] = json!(symbol);
    Ok(value)
}

/// Translate a prior close into shares effective at the destination open.
fn split_reference_price(price: i64, increment: i64, ratio: (i64, i64)) -> Result<i64, EngineRuntimeError> {
    let (numerator, denominator) = ratio;
    if price <= 0 || increment <= 0 || numerator <= 0 || denominator <= 0 {
        return Err(error("split reference inputs invalid"));
    }
    let dividend = i128::from(price).checked_mul(i128::from(denominator))
        .ok_or_else(|| error("split reference numerator overflow"))?;
    let divisor = i128::from(numerator).checked_mul(i128::from(increment))
        .ok_or_else(|| error("split reference denominator overflow"))?;
    let ticks = dividend.checked_add(divisor / 2)
        .ok_or_else(|| error("split reference rounding overflow"))? / divisor;
    let atoms = ticks.checked_mul(i128::from(increment))
        .and_then(|value| i64::try_from(value).ok())
        .filter(|value| *value > 0)
        .ok_or_else(|| error("split reference price outside atom grid"))?;
    Ok(atoms)
}

#[test]
fn split_reference_keeps_exact_notional_in_effective_share_units() {
    for (ratio, post_split_quantity, post_split_price) in [((2, 1), 200, 6_000), ((1, 2), 50, 24_000)] {
        let converted = split_reference_price(12_000, 1, ratio).unwrap();
        assert_eq!(converted, post_split_price);
        assert_eq!(i128::from(converted) * post_split_quantity, 12_000 * 100);
    }
    assert_eq!(split_reference_price(12_001, 1, (2, 1)).unwrap(), 6_001);
    assert!(split_reference_price(i64::MAX, 1, (1, 2)).is_err());
}

#[test]
fn s2_property_split_rebalance_units() {
    crate::invariant_property_tests::cases("split_rebalance", |case, rng| {
        let factor = (2 + rng.below(12)) as i64;
        let ratio = if case % 2 == 0 { (factor, 1) } else { (1, factor) };
        let tick = (1 + rng.below(32)) as i64;
        let base = (1 + rng.below(1_000_000)) as i64 * tick;
        let holding = (1 + rng.below(100_000)) as i128;
        let before_price = base * ratio.0;
        let after_price = split_reference_price(before_price, tick, ratio).unwrap();
        assert_eq!(after_price, base * ratio.1);
        assert_eq!(i128::from(before_price * ratio.1) * holding,
                   i128::from(after_price * ratio.0) * holding);
        assert!(split_reference_price(i64::MAX, tick, (1, factor)).is_err());
    });
}

type FrozenPlan = Vec<(String, i64, CashEvidenceRow, i64, cash_sources::CashSessionIntent)>;
#[allow(clippy::too_many_arguments)]
fn execute_plan(mut policies: Option<&mut PortfolioPolicies<'_>>, request: &EngineRequestV2, label: &str, mut plan: FrozenPlan,
    phase: Phase, previous_reference: bool, pre_admitted_sells: bool,
    rows_by_symbol: &BTreeMap<String, Vec<CashEvidenceRow>>,
    sources: &BTreeMap<String, SourceBar>,
    configs: &BTreeMap<String, ReducerConfig>, matchers: &mut BTreeMap<String, ExecutionMatcher>,
    wallet: &CashWallet, lineage: &mut Vec<CashFillLineageRow>, audit: &mut Vec<Value>)
    -> Result<(), EngineRuntimeError> {
    let margin=wallet.stock_policy().map_err(error)?.is_some();
    let mut ordered=Vec::new();
    for (symbol,delta,reference,prepared,intent) in plan.drain(..) {
        let held=matchers[&symbol].snapshot().map_err(error)?.reducer.position.quantity;
        let target=held.checked_add(delta).ok_or_else(||error("signed plan overflow"))?;
        let category=|held:i64,delta:i64| if held>0 && delta<0 {0} else if held<0 && delta>0 {1} else if delta<0 {2}else{3};
        if margin && held!=0 && target!=0 && held.signum()!=target.signum() {
            ordered.push((category(held,-held),symbol.clone(),-held,reference.clone(),prepared,intent.clone()));
            ordered.push((category(0,target),symbol,target,reference,prepared,intent));
        } else {ordered.push((if margin {category(held,delta)}else{if delta>0 {1}else{0}},symbol,delta,reference,prepared,intent));}
    }
    ordered.sort_by(|a,b|(a.0,&a.1).cmp(&(b.0,&b.1)));
        for (category,symbol, delta, reference, prepared_at, intent) in ordered {
            let row = rows_by_symbol[&symbol]
                .iter()
                .find(|row| row.session_label == label)
                .ok_or_else(|| error("portfolio close source missing"))?;
            let bar = &sources[&row.source_row_id];
            let close = if phase == Phase::Open { parse_utc_nanos(&bar.bar_open_timestamp) } else { parse_utc_nanos(&bar.event_timestamp) }.map_err(error)?;
            if phase == Phase::Close && row.available_ns > close {
                return Err(error("portfolio close unavailable at match"));
            }
            let side = if delta > 0 { Side::Buy } else { Side::Sell };
            let quantity = delta
                .checked_abs()
                .ok_or_else(|| error("portfolio quantity overflow"))?;
            let order_id = if previous_reference && phase == Phase::Close { format!("{}::rebalance::{}::{}", request.request_id, label, symbol) } else { format!("{}::target::{}::{:?}::{}", request.request_id, label, phase, symbol) };
            let tranche=intent.schedule.selection["tranche"]["event"]["tranche_id"].as_str();
            let order_id=if let Some(id)=tranche {format!("{order_id}::tranche:{id}")}else{order_id};
            let order_id=if margin {format!("{order_id}::stock_segment:{category}")}else{order_id};
            let matcher = matchers
                .get_mut(&symbol)
                .ok_or_else(|| error("portfolio matcher missing"))?;
            let admitted_at = if side == Side::Buy || !previous_reference {
                close
            } else {
                prepared_at
            };
            let reference_quote = ReferenceQuote {
                price: reference.close_price,
                available_at: EventKey {
                    effective_time: reference.available_ns,
                    sequence: reference.sequence,
                },
                identity: configs[&symbol].identity.clone(),
            };
            if side == Side::Sell && !pre_admitted_sells && !margin {
                matcher.admit(ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
                    event_id: format!("{order_id}::submit"), order_id: order_id.clone(), side, quantity,
                    submitted_at: EventKey { effective_time: admitted_at, sequence: wallet.next_sequence() },
                    activation: EventKey { effective_time: close, sequence: wallet.next_sequence() },
                    reference: reference_quote.clone(), time_in_force: TimeInForce::IocMarket,
                }).map_err(error)?;
            }
            // Preserve fixed quantity; affordable fill uses actual cash after preceding sells.
            let reserved_buy_cash = if side == Side::Buy || margin {
                matcher
                    .admit_conditional_cash_order(ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
                        event_id: format!("{order_id}::submit"),
                        order_id: order_id.clone(),
                        side,
                        quantity,
                        submitted_at: EventKey {
                            effective_time: admitted_at,
                            sequence: wallet.next_sequence(),
                        },
                        activation: EventKey {
                            effective_time: close,
                            sequence: wallet.next_sequence(),
                        },
                        reference: reference_quote,
                        time_in_force: TimeInForce::IocMarket,
                    })
                    .map_err(error)?
                    .reserved_buy_cash
            } else {
                0
            };
            let event_id = format!("{order_id}::match");
            let prior = &sources[&row.capacity_source_row_id];
            if prior.available_timestamp >= bar.available_timestamp {
                return Err(error("portfolio capacity is not prior completed"));
            }
            let matching = MatchingEvent {
                    event_id: event_id.clone(),
                    key: EventKey {
                        effective_time: close,
                        sequence: wallet.next_sequence(),
                    },
                    raw_price: if phase == Phase::Open { row.open_price } else { row.close_price },
                    capacity: Some(PriorCompletedCapacity {
                        quantity: row.capacity,
                        completed_at: EventKey {
                            effective_time: row.capacity_completed_ns,
                            sequence: reference.sequence,
                        },
                        source_id: row.capacity_source_row_id.clone(),
                        identity: configs[&symbol].identity.clone(),
                    }),
                    identity: configs[&symbol].identity.clone(),
                };
            let scales=&configs[&symbol].scales;
            let impact=request.simulation.cost_model.as_ref().map(|model| {
                let context=policies.as_ref().ok_or("missing liquidity context")?;
                let history=context.bars.get(&symbol).ok_or("missing liquidity history")?;
                model.liquidity_impact.quote(history,context.splits.get(&symbol),label,quantity,matching.raw_price,scales)
            }).transpose().map_err(error)?;
            let outcome=if let Some(q)=&impact {
                matcher.activate_with_impact(matching,q.nano_bps())
            } else {
                matcher.activate_scheduled_bar_proxy(matching)
            }.map_err(error)?;
            if tranche.is_some() {
                let policies=policies.as_mut().ok_or_else(||error("missing tranche ledger"))?;
                let used=policies.consumed.entry((symbol.clone(),close)).or_default();
                *used=used.checked_add(outcome.consumed_capacity).ok_or_else(||error("capacity overflow"))?;
                if *used>row.capacity || !outcome.cancellations.is_empty() || outcome.consumed_capacity!=quantity {
                    return Err(error("tranche order requires full available capacity and cash"));
                }
                let fee_model=capability_cost(request.simulation.cash_quantity_capability.as_ref().unwrap())?.fee;
                for fill in &outcome.fills {
                    let fee=crate::cash_execution_matcher::fill_fee(fill.price,fill.quantity,scales,&fee_model).map_err(error)?;
                    let gross=crate::cash_quantity::price_quantity_to_money(fill.price,fill.quantity,scales).map_err(error)?;
                    if let Some(record)=policies.tranches.fill(label,phase==Phase::Open,&symbol,&intent.schedule.selection,
                        Fill { delta: delta.signum() * fill.quantity, gross, fee }).map_err(error)? {audit.push(record);}
                }
            }
            for (index, fill) in outcome.fills.iter().enumerate() {
                lineage.push(CashFillLineageRow { target_timing: Some(json!({
                    "fill_price_field":if phase == Phase::Open {"open"} else {"close"},
                    "reference_policy":if previous_reference {"previous_completed_close"} else {"decision_completed_close"},
                    "reference_source_row_id":reference.source_row_id,"reference_available_at":reference.available_ns.to_string(),
                    "target_weights":intent.weights,"reason":intent.schedule.reason,"selection":intent.schedule.selection,"stock_segment":if margin {Some(category)}else{None},
                    "prepared_at":prepared_at.to_string(),"admitted_at":admitted_at.to_string(),"activation_at":close.to_string(),
                    "timing_assumption":if previous_reference {"conditional_auction_proxy"} else {"decision_completed_close_zero_latency_proxy"}
                })),
                    fill_id: format!("{event_id}::fill::{}::{index}", fill.order_id),
                    execution_source_row_id: row.source_row_id.clone(),
                    destination_row_id: row.source_row_id.clone(),
                    prior_capacity_source_row_id: row.capacity_source_row_id.clone(),
                    prior_capacity_source_identity: row.capacity_source_identity.clone(),
                });
            }
            if let Some(quote)=&impact {
                for link in lineage.iter_mut().rev().take(outcome.fills.len()) {
                    link.target_timing.as_mut().unwrap()["liquidity_impact"]=json!(quote);
                }
                audit.push(json!({"order_id":order_id,"session":label,"instrument":symbol,"liquidity_impact":quote}));
            }
            if !margin {for row in lineage.iter_mut().rev().take(outcome.fills.len()) {if let Some(timing)=row.target_timing.as_mut().and_then(Value::as_object_mut) {timing.remove("stock_segment");}}}
            audit.push(json!({"order_id":order_id,"instrument":symbol,"prepared_at":prepared_at.to_string(),"admitted_at":admitted_at.to_string(),"filled_at":close.to_string(),"fill_price_field":if phase == Phase::Open {"open"} else {"close"},"requested_quantity_atoms":quantity.to_string(),"reserved_buy_cash_atoms":reserved_buy_cash.to_string(),"fill_count":outcome.fills.len(),"cancel_count":outcome.cancellations.len(),"timing_assumption":if phase==Phase::Open {"conditional_opening_auction_proxy"}else{"conditional_closing_auction_proxy"}}));
        }
    Ok(())
}


#[allow(clippy::too_many_arguments)]
fn has_position(matchers: &BTreeMap<String, ExecutionMatcher>) -> Result<bool, EngineRuntimeError> {
    for matcher in matchers.values() {
        if matcher.snapshot().map_err(error)?.reducer.position.quantity != 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

#[expect(clippy::too_many_arguments, reason = "Keep pricing evidence, source identity and eligibility cutoffs explicit at this boundary")]
fn freeze_plan(fraction: Option<&crate::cash_execution_matcher::ExactWeight>, intent: &cash_sources::CashSessionIntent, label: &str, reference_session: &str,
    planning_nav: i64, symbols: &std::collections::BTreeSet<String>, scales: &ScaleSpec,
    rows_by_symbol: &BTreeMap<String, Vec<CashEvidenceRow>>, sources: &BTreeMap<String, SourceBar>,
    matchers: &BTreeMap<String, ExecutionMatcher>, audit: &mut Vec<Value>) -> Result<FrozenPlan, EngineRuntimeError> {
    freeze_plan_in_session_units(fraction, intent, label, reference_session, planning_nav, symbols,
        scales, rows_by_symbol, sources, matchers, audit, &BTreeMap::new())
}

#[allow(clippy::too_many_arguments)]
fn freeze_plan_in_session_units(fraction: Option<&crate::cash_execution_matcher::ExactWeight>, intent: &cash_sources::CashSessionIntent, label: &str, reference_session: &str,
    planning_nav: i64, symbols: &std::collections::BTreeSet<String>, scales: &ScaleSpec,
    rows_by_symbol: &BTreeMap<String, Vec<CashEvidenceRow>>, sources: &BTreeMap<String, SourceBar>,
    matchers: &BTreeMap<String, ExecutionMatcher>, audit: &mut Vec<Value>, split_ratios: &BTreeMap<String, (i64, i64)>) -> Result<FrozenPlan, EngineRuntimeError> {
    let mut plan = Vec::new();
            for symbol in symbols {
                let reference = rows_by_symbol[symbol]
                    .iter()
                    .find(|row| row.session_label == reference_session)
                    .ok_or_else(|| error("previous completed reference missing"))?;
                let destination = rows_by_symbol[symbol]
                    .iter()
                    .find(|row| row.session_label == label)
                    .ok_or_else(|| error("financial destination missing"))?;
                let bar = &sources[&destination.source_row_id];
                let quote_open = if intent.schedule.previous_reference { parse_utc_nanos(&bar.bar_open_timestamp) } else { parse_utc_nanos(&bar.event_timestamp) }.map_err(error)?;
                let open=if intent.schedule.reason=="reference_same_session_direction" {parse_utc_nanos(intent.schedule.selection["source_clock"]["decision_cutoff_timestamp"].as_str().ok_or_else(||error("same-session cutoff missing"))?).map_err(error)?}else{quote_open};
                // A preknown static close target may use a prior session published
                // exactly at today's open: activation is strictly later at close.
                let completed_boundary_close=intent.schedule.previous_reference
                    && intent.phase==Phase::Close
                    && intent.schedule.reason=="calendar.first_session" && intent.schedule.selection==json!({})
                    && reference.session_label<destination.session_label
                    && parse_utc_nanos(&bar.event_timestamp).map_err(error)?>open;
                if reference.available_ns > open || (intent.schedule.previous_reference
                    && (reference.session_label>=destination.session_label || reference.event_ns>open
                        || (reference.event_ns==open && !completed_boundary_close))) {
                    return Err(error(
                        "portfolio previous reference unavailable before session",
                    ));
                }
                use crate::unified_target_intent::{DecisionClock, ExecutionAt, IntentBinding};
                let close_ns = parse_utc_nanos(&bar.event_timestamp).map_err(error)?;
                let clock = if let Some(available) = intent.schedule.selection.get("decision_available_ns") {
                    DecisionClock::Observed {
                        source_ns: reference.event_ns,
                        available_ns: available.as_i64().ok_or_else(|| error("rank decision clock missing"))?
                            .max(reference.available_ns),
                    }
                } else if let Some(available) = intent.schedule.selection.get("decision_time_ns") {
                    // The window compiler has already proved each input's observation
                    // and publication clock. The snapshot time is frozen at entry.
                    let available_ns = available.as_str().ok_or_else(|| error("window decision clock missing"))?
                        .parse::<i64>().map_err(error)?;
                    DecisionClock::Observed { source_ns: available_ns, available_ns }
                } else if let Some(source) = intent.schedule.selection.get("preopen_reference") {
                    let value = |key: &str| {
                        parse_utc_nanos(source[key].as_str().ok_or_else(|| error("reference decision clock missing"))?)
                            .map_err(error)
                    };
                    DecisionClock::Observed {
                        source_ns: value("source_event_timestamp")?,
                        available_ns: value("source_available_timestamp")?,
                    }
                } else if let Some(source) = intent.schedule.selection.get("source_clock") {
                    let value = |key: &str| {
                        parse_utc_nanos(source[key].as_str().ok_or_else(|| error("reference decision clock missing"))?)
                            .map_err(error)
                    };
                    DecisionClock::Observed {
                        source_ns: value("selected_available_timestamp")?,
                        available_ns: value("decision_cutoff_timestamp")?,
                    }
                } else if intent.schedule.reason == "stock_maintenance_reduce_only" {
                    DecisionClock::Observed { source_ns: close_ns, available_ns: close_ns }
                } else {
                    DecisionClock::PreScheduled
                };
                let execution = match intent.phase {
                    Phase::Open => ExecutionAt::Open(quote_open),
                    Phase::Close if intent.schedule.reason == "stock_maintenance_reduce_only" =>
                        ExecutionAt::ClosingMarkProxy(close_ns),
                    Phase::Close => ExecutionAt::Close(close_ns),
                };
                let identity = matchers[symbol].intent_identity();
                let mut binding = IntentBinding::new(identity, scales, clock, execution, false);
                binding.group_id = Some(label);
                let weight = intent.compile(&binding).map_err(error)?;
                let notional = (planning_nav as i128)
                    .checked_mul(weight.numerator as i128)
                    .ok_or_else(|| error("portfolio plan notional overflow"))?;
                let held = matchers[symbol]
                    .snapshot()
                    .map_err(error)?
                    .reducer
                    .position
                    .quantity;
                let mut reference = reference.clone();
                let split_reference = if let Some(&ratio) = split_ratios.get(symbol) {
                    if !intent.schedule.previous_reference || open < quote_open {
                        return Err(error("split reference conversion requires the effective open"));
                    }
                    let old_price = reference.close_price;
                    reference.close_price = split_reference_price(old_price, scales.price_increment, ratio)?;
                    Some(json!({"effective_open_ns":quote_open.to_string(),"source_price_atoms":old_price.to_string(),
                        "target_units_price_atoms":reference.close_price.to_string(),"numerator":ratio.0,"denominator":ratio.1}))
                } else {
                    None
                };
                let target = crate::cash_execution_matcher::derive_adjusted_quantity(
                    notional, i128::from(weight.denominator), reference.close_price, scales, held, fraction,
                ).map_err(error)?;
                let delta = target
                    .checked_sub(held)
                    .ok_or_else(|| error("portfolio plan delta overflow"))?;
                let intent_timing = if intent.phase == Phase::Open && intent.schedule.reason.starts_with("reset_timer_") {
                    "sealed_preopen_reset_timer"
                } else if intent.phase == Phase::Open && intent.schedule.reason == "calendar.first_session" {
                    "first_eligible_open_prior_completed_close_sizing"
                } else if intent.phase == Phase::Open {
                    "conditional_opening_auction_proxy"
                } else if intent.schedule.previous_reference {
                    "conditional_closing_auction_proxy"
                } else {
                    "decision_completed_close_zero_latency_proxy"
                };
                let mut audit_row = json!({"session":label,"instrument":symbol,"reference_session":reference_session,"reference_source_row_id":reference.source_row_id,"reference_available_at":reference.available_ns.to_string(),"prepared_at":open.to_string(),"planning_nav_atoms":planning_nav.to_string(),"target_quantity_atoms":target.to_string(),"held_quantity_atoms":held.to_string(),"delta_quantity_atoms":delta.to_string(),"target_weights":intent.weights,"reason":intent.schedule.reason,"selection":intent.schedule.selection,"timing_assumption":intent_timing});
                if let Some(conversion) = split_reference {
                    audit_row["split_reference_conversion"] = conversion;
                }
                audit.push(audit_row);
                if delta != 0 {
                    let mut frozen=intent.clone();
                    if matchers[symbol].snapshot().map_err(error)?.reducer.stock_margin.is_some() {frozen.schedule.selection["planning_nav_atoms"]=json!(planning_nav.to_string());}
                    plan.push((symbol.clone(), delta, reference, open,frozen));
                }
            }
    Ok(plan)
}

#[expect(clippy::too_many_arguments, reason = "Keep route, source, timeline and cancellation inputs explicit at the execution boundary")]
pub(super) fn execute_with_callbacks(
    request: &EngineRequestV2, plan: CompiledRoutePlan, bundle: &RuntimeMarketDataBundle,
    manifest: &MarketDataBundleV3, bundle_root: &str,
    output: Option<&str>, run_id: Option<&str>, materialization: ResultMaterializationV1,
    canceled: &dyn Fn() -> bool, progress: &dyn Fn(Value),
    snapshot: Option<PortfolioEvidenceSnapshot<'_>>,
) -> Result<Value, EngineRuntimeError> {
    let capability = request
        .simulation
        .cash_quantity_capability
        .as_ref()
        .ok_or_else(|| error("cash capability missing"))?;
    let margin = plan.cash == Some(CashSchema::StockMargin);
    let valuation_model=if margin {"sealed_raw_common_close_shared_stock_margin_r2"}else{"sealed_raw_common_close_shared_wallet_r1"};
    let timing = &capability["execution_timing"];
    let route = plan.route;
    if route == RuntimeRoute::DailyRank && !stock_rank_next_open_timing(&request.simulation.fill_model) {
        return unsupported("cash ranked portfolio requires completed-close decisions and next-session open execution");
    }
    let timing_assumption=match route {
        _ if request.simulation.execution.is_some()=>"event_first_eligible_open_fixed_session_close",
        RuntimeRoute::DailyRank | RuntimeRoute::SingleAssetSignal => "prior_completed_close_decision_next_session_open_proxy",
        RuntimeRoute::ResetTimer => "sealed_preopen_reset_timer",
        RuntimeRoute::FixedAllocation if request.simulation.fill_model["actions"][0]["price"] == "open" =>
            "first_eligible_open_prior_completed_close_sizing",
        RuntimeRoute::CalendarOverlay if request.strategy.decision_plan.rebalance.get("event_window").is_some()=>"frozen_decision_scheduled_auction",
        RuntimeRoute::CalendarOverlay=>"calendar_known_open_then_completed_close_proxy",
        _=>"conditional_closing_auction_proxy",
    };
    if timing["reference_policy"] != "previous_completed_close" || timing["rebalance_ordering"] != if margin {"reduce_then_short_then_long"}else{"sell_then_canonical_buy"}
        || materialization != ResultMaterializationV1::Full {
        return unsupported("cash targets require explicit reference timing, canonical sells then buys, and full materialization");
    }
    let symbols = request
        .data_requirements
        .symbols
        .iter()
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    if let Some(policies) = capability["instrument_policies"].as_object() {
        if policies.keys().any(|symbol| !symbols.contains(symbol)) {
            return unsupported("unknown instrument policy symbol");
        }
    }
    let scales = capability_scales(capability)?;
    let cost = capability_cost(capability)?;
    let initial_cash = request
        .simulation
        .account
        .starting_balance_atoms
        .as_ref()
        .ok_or_else(|| error("cash balance missing"))?
        .parse::<i64>()
        .map_err(error)?;
    let wallet = CashWallet::new(
        initial_cash,
        capability["base_currency"]
            .as_str()
            .unwrap_or_default()
            .into(),
        &scales,
    )
    .map_err(error)?;
    if margin {wallet.enable_stock_margin(crate::stock_margin::StockMarginPolicy::parse(&capability["stock_margin_policy"]).map_err(error)?).map_err(error)?;}
    // Physical bars must never consume unavailable decision prehistory prices.
    // Impact needs actual completed bars, including sealed warm-up. Sparse
    // decision-only prehistory remains ineligible for monetary calculations.
    let physical_bundle = if margin && route == RuntimeRoute::DailyRank && request.simulation.cost_model.is_none() {
        evaluation_bundle(request, bundle)?
    } else { bundle.clone() };
    let boundary = |operation: &str, state: &str| {
        progress(json!({"stage":"backtester", "phase":"source_preparation_work",
            "operation_phase":"portfolio_prepare", "operation":operation, "state":state,
            "candidate_completed":0, "candidate_total":1}));
    };
    if canceled() { return Err(EngineRuntimeError::Canceled); }
    boundary("prepare_runtime_streams", "started");
    let prepared = prepare_runtime_streams(request, &physical_bundle)?;
    boundary("prepare_runtime_streams", "completed");
    let (stock, captured_collectors) = if let Some(snapshot) = snapshot {
        if snapshot.content_hash != manifest.seal.content_hash || snapshot.collectors.keys().cloned().collect::<std::collections::BTreeSet<_>>() != symbols {
            return Err(error("portfolio captured source identity differs"));
        }
        (snapshot.stock, Some(snapshot.collectors))
    } else {
        let stock = match &manifest.tables.stock_basis_action_evidence {
            Some(spec) => crate::market_data_kernel::read_stock_basis_rows(&Path::new(bundle_root).join(&spec.path)).map_err(EngineRuntimeError::InvalidBundle)?,
            None => BTreeMap::new(),
        };
        (stock, None)
    };
    let mut rows_by_symbol = BTreeMap::new();
    let mut bars_by_symbol = BTreeMap::new();
    let mut sources = BTreeMap::new();
    let mut policies = BTreeMap::new();
    let mut configs = BTreeMap::new();
    let mut settlements = BTreeMap::new();
    let mut stock_by_symbol = BTreeMap::new();
    for symbol in &symbols {
        let policy = effective(capability, symbol)?;
        if matches!(policy["stock_price_basis_policy"]["schema_version"].as_str(),Some("stock_price_basis_authoring.v1"|"stock_price_basis_authoring.v2")) {
            return unsupported("stock_source_binding_required_before_finance");
        }
    }
    let mut collectors = if let Some(collectors) = captured_collectors {
        collectors
    } else {
        if canceled() { return Err(EngineRuntimeError::Canceled); }
        boundary("portfolio_replay", "started");
        let mut observer = PortfolioReplayObserver {
            collectors: symbols.iter().map(|symbol| (symbol.clone(), CashEvidenceCollector {
                target_symbol: symbol.clone(), ..Default::default()
            })).collect(),
            canceled, progress, rows: 0,
        };
        replay_market_data_bundle_v3_with_consumer(
            MarketDataBundleV3ReplayInput {
                manifest: manifest.clone(), bundle_root: bundle_root.into(), batch_rows: 1024,
            },
            &mut observer,
        ).map_err(|message| if canceled() && message.contains("runtime_source_preparation_canceled") {
            EngineRuntimeError::Canceled
        } else { error(message) })?;
        boundary("portfolio_replay", "completed");
        observer.collectors
    };
    for symbol in &symbols {
        let policy = effective(capability, symbol)?;
        if canceled() { return Err(EngineRuntimeError::Canceled); }
        let mut collector = collectors.remove(symbol)
            .ok_or_else(|| error("portfolio evidence collector missing"))?;
        collector
            .rows
            .sort_by_key(|row| (row.event_ns, row.sequence));
        validate_v3_evidence(&collector.rows, symbol, &policy, manifest)?;
        let mut bars = prepared
            .execution_bars_by_symbol
            .get(symbol)
            .ok_or_else(|| error("portfolio execution bars missing"))?
            .clone();
        if margin {bind_stock_margin_bar_ordinals(symbol, &mut bars, &collector.rows)?;}
        let symbol_stock = stock
            .iter()
            .filter(|(_, row)| row.symbol == *symbol)
            .map(|(key, row)| (key.clone(), row.clone()))
            .collect::<BTreeMap<_, _>>();
        super::super::cash_corporate_actions::validate_stock_action_sources(
            &symbol_stock,
            &policy,
        )?;
        let financial_stock=crate::market_data_kernel::stock_share_units::financial_rows(&symbol_stock,&policy["stock_price_basis_policy"],&scales).map_err(error)?;
        if crate::market_data_kernel::stock_share_units::restores(&policy["stock_price_basis_policy"])
            && manifest.tables.stock_basis_action_evidence.as_ref().and_then(|spec|spec.stock_price_basis_policy.as_ref())!=Some(&policy["stock_price_basis_policy"]) {
                return unsupported("bound restoration policy differs from sealed producer");
            }
        let by_session = financial_stock
            .values()
            .filter(|row| row.scope == "execution_parent")
            .map(|row| (row.session_label.as_str(), row))
            .collect::<BTreeMap<_, _>>();
        for bar in &mut bars {
            if !symbol_stock.is_empty() {
                let row = by_session
                    .get(bar.session_label.as_str())
                    .ok_or_else(|| error("portfolio raw stock parent missing"))?;
                bar.open = row.quote_open;
                bar.high = row.quote_high;
                bar.low = row.quote_low;
                bar.close = row.quote_close;
                bar.volume = row.quote_volume;
            }
        }
        if bars
            .iter()
            .map(|bar| bar.session_label.as_str())
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != bars.len()
        {
            return unsupported(
                "cash fixed portfolio requires one execution bar per instrument/session",
            );
        }
        bind_financial_parents(&collector.rows, &bars, request.workflow.window.is_some(), &mut sources)?;
        let enabled =
            crate::cash_quantity_contract::corporate_actions_enabled(&policy).map_err(error)?;
        if enabled {
            crate::market_data_kernel::require_stock_action_coverage(&symbol_stock)
                .map_err(error)?;
        }
        settlements.insert(
            symbol.clone(),
            if enabled {
                build_stock_settlement_schedule(
                    &symbol_stock,
                    request
                        .simulation
                        .account
                        .dividend_settlement_policy
                        .as_ref(),
                )?
            } else {
                BTreeMap::new()
            },
        );
        let identity = ReducerIdentity {
            execution_id: request.request_id.clone(),
            candidate_id: request.strategy.strategy_id.clone(),
            account_id: request.request_id.clone(),
            strategy_id: request.strategy.strategy_id.clone(),
            base_currency: wallet.currency.clone(),
            instrument: symbol.clone(),
        };
        configs.insert(
            symbol.clone(),
            ReducerConfig {
                scales: scales.clone(),
                initial_cash,
                identity,
            },
        );
        policies.insert(symbol.clone(), policy);
        stock_by_symbol.insert(symbol.clone(), financial_stock);
        rows_by_symbol.insert(symbol.clone(), collector.rows);
        bars_by_symbol.insert(symbol.clone(), bars);
    }
    let first_symbol = symbols
        .first()
        .ok_or_else(|| error("portfolio symbols empty"))?;
    let identity = configs[first_symbol].identity.clone();
    let mut context = matcher_context(&identity, initial_cash, &scales, &cost);
    context.source_key = format!("{}:{}", manifest.seal.content_hash, request.request_hash);
    context.account_state_key = format!(
        "{}:{}:shared_candidate_wallet",
        identity.account_id, initial_cash
    );
    let run_id = run_id
        .filter(|id| !id.is_empty())
        .unwrap_or(&request.request_id);
    let run_root = Path::new(output.ok_or_else(|| error("cash portfolio output missing"))?)
        .join("cash-runtime-v230")
        .join(safe_component(run_id));
    std::fs::create_dir_all(
        run_root
            .parent()
            .ok_or_else(|| error("cash portfolio root missing"))?,
    )
    .map_err(error)?;
    std::fs::create_dir(&run_root).map_err(error)?;
    // Projection, validation and attribution still need the journal after Parquet publication.
    // Keep it private to this execution, including for stock-margin and benchmark accounts.
    let temporary = tempfile::tempdir().map_err(error)?;
    let sink_path = temporary.path().join("cash_financial_events.sqlite3");
    let sink = Arc::new(Mutex::new(
        CashEventSink::open_with_context(&sink_path, RetentionMode::Full, context.clone())
            .map_err(error)?,
    ));
    sink.lock().map_err(error)?.begin_run().map_err(error)?;
    let mut matchers = BTreeMap::new();
    for (symbol, config) in &configs {
        let mut matcher =
            ExecutionMatcher::new_with_cost(config.clone(), cost.clone()).map_err(error)?;
        matcher
            .attach_shared_account(wallet.clone(), Some(sink.clone()))
            .map_err(error)?;
        matchers.insert(symbol.clone(), matcher);
    }
    let window = request
        .workflow
        .window
        .as_ref()
        .ok_or_else(|| error("portfolio financial window missing"))?;
    let session_sets = rows_by_symbol
        .values()
        .map(|rows| {
            rows.iter()
                .map(|row| row.session_label.clone())
                .collect::<std::collections::BTreeSet<_>>()
        })
        .collect::<Vec<_>>();
    let sessions = session_sets
        .iter()
        .skip(1)
        .fold(session_sets[0].clone(), |common, set| {
            common.intersection(set).cloned().collect()
        });
    let financial = sessions
        .iter()
        .filter(|label| **label >= window.start && **label <= window.end)
        .cloned()
        .collect::<Vec<_>>();
    let financial_set = financial
        .iter()
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    if session_sets.iter().any(|set| {
        set.iter()
            .filter(|label| **label >= window.start && **label <= window.end)
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
            != financial_set
    }) {
        return unsupported(
            "cash fixed portfolio financial sessions must have complete common source coverage",
        );
    }
    if canceled() { return Err(EngineRuntimeError::Canceled); }
    boundary("target_intents_prepare", "started");
    let mut audit = Vec::new();
    let prior = sessions.iter().rfind(|label| **label < window.start);
    let events=request.simulation.execution.as_ref();
    if events.is_some() || request.simulation.cost_model.is_some() {
        for cal in crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements).map_err(error)? {
            cal.check_session_sequence(&financial).map_err(error)?;
        }
    }
    let mut execution=PortfolioPolicies {
        bars:&bars_by_symbol,
        splits:crate::execution_policy::split_history(&stock),
        tranches:Book::new(events,&financial,&bars_by_symbol,&scales).map_err(error)?,
        consumed:BTreeMap::new(),
    };
    let mut target_sessions = if events.is_some() {vec![Vec::new();financial.len()]} else {
        cash_sources::prepare(request, plan, bundle, &financial, manifest, &mut audit, prior.is_some())?
    };
    boundary("target_intents_prepare", "completed");
    let first=financial.first().ok_or_else(||error("financial session missing"))?;
    let first_intents = target_sessions.first_mut().ok_or_else(|| error("initial target session missing"))?;
    let requires_prior = |intent: &cash_sources::CashSessionIntent| {
        intent.phase == Phase::Open || intent.schedule.previous_reference
    };
    let first_nonzero = !execution.tranches.actions(first, true).is_empty()
        || first_intents.iter().any(|intent| requires_prior(intent)
            && intent.weights.values().any(|weight| weight.as_f64().is_none_or(|w| w != 0.0)));
    let (mut previous,bootstrap_flat)=crate::stock_margin::initial_reference_session(prior.map(String::as_str),first,first_nonzero).map_err(error)?;
    let opening_reference_session = previous.clone();
    if bootstrap_flat {
        // Omit only no-op targets that would otherwise require a prior mark.
        // A close decision still runs at its own declared clock.
        first_intents.retain(|intent| !requires_prior(intent));
    }
    let mut interest_schedule = BTreeMap::new();
    if let Some(policy) = &request.simulation.account.idle_cash_interest_policy {
        for cal in crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements).map_err(error)? {
            cal.check_session_sequence(&financial).map_err(error)?;
        }
        let seed = evaluation_seed_context_for_effective_context(request, bundle.effective_scoring_context.as_ref())?;
        let histories = bundle.window_reference_histories(request, seed.as_ref()).map_err(error)?;
        let history = histories.get(&policy.rate_feature_id).ok_or_else(|| error("sealed interest curve missing"))?;
        let feature = request.data_requirements.external_features.iter().find(|f| f.feature_id == policy.rate_feature_id)
            .ok_or_else(|| error("rate feature missing"))?;
        let crate::engine_request::ExternalFeatureAvailabilityV1::ExplicitColumn { max_age, .. } = &feature.availability else {
            return Err(error("interest curve requires explicit available timestamps"));
        };
        let max_age = crate::engine_request::parse_external_feature_max_age_ns(max_age).map_err(error)?;
        let curve = crate::idle_cash_interest::sealed_curve(history, &policy.rate_feature_id).map_err(error)?;
        let clocks: BTreeMap<_, _> = bundle.session_windows.iter().map(|row| (&row.session_label, row)).collect();
        for pair in financial.windows(2) {
            let start = clocks.get(&pair[0]).ok_or_else(|| error("interest fixing session missing"))?;
            let end = clocks.get(&pair[1]).ok_or_else(|| error("interest posting session missing"))?;
            let cutoff = parse_utc_nanos(&start.close_timestamp).map_err(error)?;
            let open = parse_utc_nanos(&end.open_timestamp).map_err(error)?;
            let index = curve.partition_point(|f| f.available_ns < cutoff);
            let fixing = index.checked_sub(1).and_then(|i| curve.get(i)).ok_or_else(|| error("no published idle cash rate at fixing"))?;
            if cutoff.checked_sub(fixing.available_ns).is_none_or(|age| age > max_age) {
                return Err(error("idle cash rate exceeds declared maximum age"));
            }
            let accrual = crate::idle_cash_interest::Accrual {
                policy: policy.clone(), period_start: pair[0].clone(), period_end: pair[1].clone(),
                fixing_cutoff_ns: cutoff, source_row_id: fixing.source_row_id.clone(), available_time_ns: fixing.available_ns,
                rate_nano: fixing.rate_nano, principal_atoms: 0, interest_atoms: 0,
            };
            if interest_schedule.insert(open, accrual).is_some() {return Err(error("ambiguous interest session"));}
        }
    }
    let mut previous_nav = initial_cash;
    let mut applied = std::collections::BTreeSet::new();
    let mut validation_rows = Vec::new();
    let mut global_rows = Vec::new();
    let policy = crate::rebalance_policy::RebalancePolicy::from_contract(&request.strategy.decision_plan.rebalance).map_err(error)?;
    let mut lineage = Vec::new();
    let mut reinvestments = super::super::cash_reinvestment::Reinvestments::new(request.simulation.account.dividend_reinvestment_policy.as_ref()).map_err(error)?;

    // An initial open fill must retain a causal mark before any current close exists.
    // Only the already completed common reference session is eligible here.
    if !bootstrap_flat && (!execution.tranches.actions(first,true).is_empty() || target_sessions.first().is_some_and(|intents| intents.iter().any(|intent| intent.phase == Phase::Open))) {
        let mut first_open_ns = i64::MAX;
        let first_session = financial.first().ok_or_else(|| error("initial open session missing"))?;
        for symbol in &symbols {
            let row = rows_by_symbol[symbol].iter().find(|row| &row.session_label == first_session).ok_or_else(|| error("initial open source missing"))?;
            first_open_ns = first_open_ns.min(parse_utc_nanos(&sources[&row.source_row_id].bar_open_timestamp).map_err(error)?);
        }
        initialize_open_reference_marks(&request.request_id, &previous, first_open_ns, &symbols, &rows_by_symbol, &mut matchers, &mut validation_rows)?;
    }
    let mut last_progress = std::time::Instant::now();
    for (session_index, label) in financial.iter().enumerate() {
        if canceled() { return Err(EngineRuntimeError::Canceled); }
        with_cash_basket(&mut matchers, &wallet, &sink, label, |matchers| {
            if session_index > 0 && request.simulation.account.idle_cash_interest_policy.is_some() {
                let row = rows_by_symbol[first_symbol].iter().find(|r| r.session_label == *label).ok_or_else(|| error("interest open missing"))?;
                let open = parse_utc_nanos(&sources[&row.source_row_id].bar_open_timestamp).map_err(error)?;
                let mut accrual = interest_schedule.get(&open).ok_or_else(|| error("interest open differs from calendar"))?.clone();
                accrual.principal_atoms = wallet.interest_principal().map_err(error)?;
                accrual.interest_atoms = accrual.amount(scales.money_increment).map_err(error)?;
                let id = format!("{}::cash-interest::{}", identity.account_id, label);
                matchers.get_mut(first_symbol).ok_or_else(|| error("interest wallet missing"))?.apply_cash_interest(
                    &id, EventKey { effective_time: open, sequence: wallet.next_sequence() }, accrual
                ).map_err(error)?;
            }
            let intents = &target_sessions[session_index];
            let mut split_ratios = BTreeMap::new();
            if intents.iter().any(|intent| intent.schedule.previous_reference) {
                for symbol in &symbols {
                    let row = rows_by_symbol[symbol].iter().find(|row| row.session_label == *label)
                        .ok_or_else(|| error("portfolio session evidence missing"))?;
                    let action = stock_by_symbol[symbol].get(&row.source_row_id);
                    if let Some(ratio) = action.and_then(|action| action.stock_splits).filter(|ratio| *ratio != 0.0) {
                        if margin {
                            return unsupported("rebalance_split_reference_units_unresolved");
                        }
                        split_ratios.insert(symbol.clone(), super::cash_corporate_actions::split_ratio(ratio)?);
                    }
                }
            }
            let mut open_intent = intents.iter().find(|intent| intent.phase == Phase::Open);
            if route == RuntimeRoute::SingleAssetSignal {
                // Only actual fills change position state. A repeated entry cannot
                // top up a holding, and an unfilled order can retry on a new signal.
                let invested = has_position(matchers)?;
                open_intent = open_intent.filter(|intent| (intent.schedule.reason == "exit") == invested);
            }
            let close_intent = intents.iter().find(|intent| intent.phase == Phase::Close);
            if intents.iter().filter(|intent| intent.phase == Phase::Open).count() > 1
                || intents.iter().filter(|intent| intent.phase == Phase::Close).count() > 1 {
                return unsupported("multiple target actions in one phase unsupported");
            }
            let freeze = |matchers: &BTreeMap<String, ExecutionMatcher>, audit: &mut Vec<Value>| -> Result<_, EngineRuntimeError> {
                let fraction = policy.fraction(has_position(matchers)?);
                let size = |intent: &cash_sources::CashSessionIntent, audit: &mut Vec<Value>| {
                    freeze_plan_in_session_units(fraction, intent, label, &previous, previous_nav, &symbols,
                        &scales, &rows_by_symbol, &sources, matchers, audit, &split_ratios)
                };
                let open_plan = open_intent.map(|intent| size(intent, audit)).transpose()?;
                let close_plan = close_intent.filter(|intent| intent.schedule.previous_reference)
                    .map(|intent| size(intent, audit)).transpose()?.unwrap_or_default();
                Ok((open_plan, close_plan))
            };
            let frozen = if split_ratios.is_empty() { Some(freeze(matchers, &mut audit)?) } else { None };
            for symbol in &symbols {
                let row = rows_by_symbol[symbol]
                    .iter()
                    .find(|row| row.session_label == *label)
                    .ok_or_else(|| error("portfolio session evidence missing"))?;
                if events.is_some() && execution.tranches.holds(symbol)
                    && stock_by_symbol[symbol].get(&row.source_row_id).is_some_and(|a|
                        a.stock_splits.is_some_and(|v|v!=0.) || a.dividends.is_some_and(|v|v!=0.)) {
                    return Err(error("held tranches require action-free share units and cash flows"));
                }
                let receipts = apply_stock_actions(
                    matchers
                        .get_mut(symbol)
                        .ok_or_else(|| error("portfolio matcher missing"))?,
                    &stock_by_symbol[symbol],
                    &settlements[symbol],
                    &mut applied,
                    row,
                    &bars_by_symbol[symbol],
                    &policies[symbol],
                    request
                        .simulation
                        .account
                        .dividend_settlement_policy
                        .as_ref(),
                )?;
                reinvestments.register(receipts).map_err(error)?;
                if reinvestments.activation_needed(symbol) {
                let bar=&sources[&row.source_row_id];
                let open=parse_utc_nanos(&bar.bar_open_timestamp).map_err(error)?;
                let event_id=format!("{}::reinvestment-open::{}::{symbol}",request.request_id,label);
                let outcome=matchers.get_mut(symbol).ok_or_else(||error("portfolio matcher missing"))?.activate_next_bar_open_proxy(MatchingEvent {
                    event_id:event_id.clone(),key:EventKey{effective_time:open,sequence:wallet.next_sequence()},raw_price:row.open_price,
                    capacity:Some(PriorCompletedCapacity{quantity:row.capacity,completed_at:EventKey{effective_time:row.capacity_completed_ns,sequence:row.sequence.saturating_sub(1)},source_id:row.capacity_source_row_id.clone(),identity:configs[symbol].identity.clone()}),identity:configs[symbol].identity.clone()}).map_err(error)?;
                reinvestments.record_fills(&outcome,&scales,&cost).map_err(error)?;
                for (index,fill) in outcome.fills.iter().enumerate() {lineage.push(CashFillLineageRow{target_timing:None,fill_id:format!("{event_id}::fill::{}::{index}",fill.order_id),execution_source_row_id:row.source_row_id.clone(),destination_row_id:row.source_row_id.clone(),prior_capacity_source_row_id:row.capacity_source_row_id.clone(),prior_capacity_source_identity:row.capacity_source_identity.clone()});}
                }
            }
            let (open_plan, mut plan) = match frozen {
                Some(plan) => plan,
                None => freeze(matchers, &mut audit)?,
            };
            let run_tranches = |entry:bool, execution:&mut PortfolioPolicies<'_>, matchers:&mut BTreeMap<String,ExecutionMatcher>,
                    lineage:&mut Vec<CashFillLineageRow>, audit:&mut Vec<Value>| -> Result<(), EngineRuntimeError> {
                let phase=if entry { Phase::Open } else { Phase::Close };
                for action in execution.tranches.actions(label,entry).to_owned() {
                    let symbol=&action.event.symbol;
                    let rows=&rows_by_symbol[symbol];
                    let reference_session=if entry {&previous} else {label};
                    let reference=rows.iter().find(|r| &r.session_label==reference_session)
                        .ok_or_else(||error("tranche completed quote missing"))?;
                    let bar=&sources[&rows.iter().find(|r| &r.session_label==label)
                        .ok_or_else(||error("tranche destination missing"))?.source_row_id];
                    let prepared=parse_utc_nanos(if entry {&bar.bar_open_timestamp}else{&bar.event_timestamp}).map_err(error)?;
                    if reference.available_ns>prepared || (entry && reference.available_ns==prepared) {
                        return Err(error("tranche reference unavailable"));
                    }
                    let intent=cash_sources::cash_intent(phase,entry,BTreeMap::new(),"event_tranches",action.selection());
                    let order=vec![(symbol.clone(),action.delta,reference.clone(),prepared,intent)];
                    execute_plan(Some(execution),request,label,order,phase,entry,false,&rows_by_symbol,&sources,
                        &configs,matchers,&wallet,lineage,audit)?;
                }
                Ok(())
            };
            if events.is_some() {
                run_tranches(true,&mut execution,matchers,&mut lineage,&mut audit)?;
                let prices=rows_by_symbol.iter().filter_map(|(s,rows)|rows.iter()
                    .find(|r|&r.session_label==label).map(|r|(s.clone(),r.open_price))).collect();
                execution.tranches.check_open(&prices,&scales,wallet.cash(),&request.simulation.risk).map_err(error)?;
            }
            if let Some(open_plan) = open_plan {
                execute_plan(Some(&mut execution),request, label, open_plan, Phase::Open, true, false,
                    &rows_by_symbol, &sources, &configs, matchers, &wallet, &mut lineage, &mut audit)?;
            }
            for (symbol, delta, reference, prepared_at, _) in &plan {
                if margin || *delta >= 0 {
                    continue;
                }
                let row = rows_by_symbol[symbol]
                    .iter()
                    .find(|row| row.session_label == *label)
                    .ok_or_else(|| error("portfolio sell destination missing"))?;
                let close =
                    parse_utc_nanos(&sources[&row.source_row_id].event_timestamp).map_err(error)?;
                let order_id = format!("{}::rebalance::{}::{}", request.request_id, label, symbol);
                matchers
                    .get_mut(symbol)
                    .ok_or_else(|| error("portfolio sell matcher missing"))?
                    .admit(ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
                        event_id: format!("{order_id}::submit"),
                        order_id,
                        side: Side::Sell,
                        quantity: delta
                            .checked_abs()
                            .ok_or_else(|| error("sell quantity overflow"))?,
                        submitted_at: EventKey {
                            effective_time: *prepared_at,
                            sequence: wallet.next_sequence(),
                        },
                        activation: EventKey {
                            effective_time: close,
                            sequence: wallet.next_sequence(),
                        },
                        reference: ReferenceQuote {
                            price: reference.close_price,
                            available_at: EventKey {
                                effective_time: reference.available_ns,
                                sequence: reference.sequence,
                            },
                            identity: configs[symbol].identity.clone(),
                        },
                        time_in_force: TimeInForce::IocMarket,
                    })
                    .map_err(error)?;
            }
            // Published current closes are marks before close matching; plan remains immutable.
            for symbol in &symbols {
                let row = rows_by_symbol[symbol]
                    .iter()
                    .find(|row| row.session_label == *label)
                    .ok_or_else(|| error("portfolio mark source missing"))?;
                let mut snapshots = Vec::new();
                if let Some(reason) = apply_v3_valuation_mark(
                    matchers
                        .get_mut(symbol)
                        .ok_or_else(|| error("portfolio matcher missing"))?,
                    &format!("{}::pretrade", request.request_id),
                    row,
                    &mut snapshots,
                    &mut validation_rows,
                )? {
                    return Err(error(reason));
                }
            }
            if let Some(policy)=wallet.stock_policy().map_err(error)?.filter(|p|p.borrow_bps>0) {
                for symbol in &symbols {
                    let quantity=matchers[symbol].snapshot().map_err(error)?.reducer.position.quantity;
                    if quantity>=0 {continue;}
                    let row=rows_by_symbol[symbol].iter().find(|r|r.session_label==*label).ok_or_else(||error("stock borrow session source missing"))?;
                    let q=quantity.checked_abs().ok_or_else(||error("stock borrow quantity overflow"))?;
                    let notional=crate::cash_quantity::price_quantity_to_money(row.close_price,q,&scales).map_err(error)?;
                    let fee=policy.borrow_fee(notional,scales.money_increment).map_err(error)?;
                    let source=crate::cash_quantity::cash_event_sink::StockBorrowPayloadV1{schema_version:"stock_borrow_source.v1".into(),session_label:label.clone(),source_row_id:row.source_row_id.clone()};
                    let id=format!("{}::stock-borrow::{}::{}",configs[symbol].identity.account_id,symbol,label);
                    matchers.get_mut(symbol).ok_or_else(||error("stock borrow matcher missing"))?.apply_stock_borrow(&id,EventKey{effective_time:row.event_ns,sequence:wallet.next_sequence()},source,q,row.close_price,fee).map_err(error)?;
                }
            }
            let maintenance=margin && wallet.stock_margin_snapshot().map_err(error)?.is_some_and(|s|s["maintenance_breached"]==true);
            if events.is_some() {
                if maintenance {return Err(error("tranche margin maintenance breached"));}
                run_tranches(false,&mut execution,matchers,&mut lineage,&mut audit)?;
            }
            if maintenance {
                let trigger=wallet.stock_margin_snapshot().map_err(error)?.ok_or_else(||error("stock margin trigger snapshot missing"))?;
                let forced=cash_sources::cash_intent(Phase::Close, false, symbols.iter().map(|s|(s.clone(),json!(0))).collect(),
                    "stock_maintenance_reduce_only", json!({"maintenance_trigger":trigger}));
                let reduced=freeze_plan(None, &forced,label,label,wallet.equity().map_err(error)?,&symbols,&scales,&rows_by_symbol,&sources,matchers,&mut audit)?;
                execute_plan(Some(&mut execution),request,label,reduced,Phase::Close,false,false,&rows_by_symbol,&sources,&configs,matchers,&wallet,&mut lineage,&mut audit)?;
            }
            if let Some(intent) = close_intent.filter(|_|!maintenance) {
                if !intent.schedule.previous_reference {
                    plan = freeze_plan(policy.fraction(has_position(matchers)?), intent, label, label, wallet.equity().map_err(error)?, &symbols,
                        &scales, &rows_by_symbol, &sources, matchers, &mut audit)?;
                }
                execute_plan(Some(&mut execution),request, label, plan, Phase::Close, intent.schedule.previous_reference, intent.schedule.previous_reference,
                    &rows_by_symbol, &sources, &configs, matchers, &wallet, &mut lineage, &mut audit)?;
            }
            if margin && wallet.equity().map_err(error)?<=0 {return Err(error("stock_margin_bankruptcy_physical_ledger"));}
            if margin && close_intent.is_some_and(|intent|intent.weights.values().all(|w|w.as_f64()==Some(0.0))) && matchers.values().any(|m|m.snapshot().is_ok_and(|s|s.reducer.position.quantity!=0)) {return Err(error("stock_required_flatten_unresolved"));}
            let mut positions = serde_json::Map::new();
            for symbol in &symbols {
                let row = rows_by_symbol[symbol]
                    .iter()
                    .find(|row| row.session_label == *label)
                    .ok_or_else(|| error("portfolio final mark source missing"))?;
                let mut snapshots = Vec::new();
                if let Some(reason) = apply_v3_valuation_mark(
                    matchers
                        .get_mut(symbol)
                        .ok_or_else(|| error("portfolio matcher missing"))?,
                    &request.request_id,
                    row,
                    &mut snapshots,
                    &mut validation_rows,
                )? {
                    return Err(error(reason));
                }
                let snapshot = matchers[symbol].snapshot().map_err(error)?.reducer;
                let ValuationSnapshot::Available {
                    market_value,
                    unrealized,
                    ..
                } = snapshot.valuation
                else {
                    return Err(error("portfolio final valuation unavailable"));
                };
                positions.insert(symbol.clone(),json!({"price_scale":scales.price_scale.to_string(),"quantity_scale":scales.quantity_scale.to_string(),"money_scale":scales.money_scale.to_string(),"price_increment":scales.price_increment.to_string(),"quantity_increment":scales.quantity_increment.to_string(),"money_increment":scales.money_increment.to_string(),"quantity_atoms":snapshot.position.quantity.to_string(),"basis_atoms":snapshot.position.gross_basis.to_string(),"entry_fee_pool_atoms":snapshot.position.entry_fee_pool.to_string(),"realized_pnl_atoms":snapshot.position.realized.to_string(),"market_value_atoms":market_value.to_string(),"unrealized_atoms":unrealized.to_string(),"receivable_atoms":snapshot.corporate_action_receivable_atoms.to_string(),"mark_price_atoms":row.close_price.to_string(),"source_row_id":row.source_row_id,"cycle_id":snapshot.position.cycle_id.map(|id|id.to_string())}));
            }
            if margin {for position in positions.values_mut() {position["position_scope"]=json!("signed_netting");}}
            let mut global = validation_rows
                .last()
                .ok_or_else(|| error("portfolio global mark missing"))?
                .clone();
            global.positions = Some(Value::Object(positions));
            global.cash_atoms = wallet.cash().to_string();
            global.nav_atoms = wallet.equity().map_err(error)?.to_string();
            global.receivable_atoms = wallet.receivable().map_err(error)?.to_string();
            global.market_value_atoms = wallet
                .equity()
                .map_err(error)?
                .checked_sub(wallet.cash())
                .and_then(|value| value.checked_sub(wallet.receivable().ok()?))
                .ok_or_else(|| error("portfolio market value overflow"))?
                .to_string();
            global.unrealized_atoms = global
                .positions
                .as_ref()
                .and_then(Value::as_object)
                .ok_or_else(|| error("positions shape"))?
                .values()
                .try_fold(0i64, |sum, position| {
                    sum.checked_add(
                        position["unrealized_atoms"]
                            .as_str()
                            .ok_or_else(|| error("unrealized exact atoms missing"))?
                            .parse::<i64>()
                            .map_err(error)?,
                    )
                    .ok_or_else(|| error("unrealized overflow"))
                })?
                .to_string();
            for symbol in reinvestments.ordered_symbols() {
                let reference=rows_by_symbol[&symbol].iter().find(|row|row.session_label==*label).ok_or_else(||error("reinvestment reference missing"))?;
                let next=rows_by_symbol[&symbol].iter().filter(|row|row.session_label>*label && row.session_label<=window.end).min_by_key(|row|row.session_label.clone());
                let next_open=next.map(|row|parse_utc_nanos(&sources[&row.source_row_id].bar_open_timestamp)).transpose().map_err(error)?;
                let weight=request.strategy.decision_plan.allocation["weights"].get(&symbol).cloned().unwrap_or(json!(0));
                let positive=super::super::position_decision::exact_allocation_weight(&weight).map_err(error)?.numerator>0;
                reinvestments.decide(&symbol,matchers.get_mut(&symbol).ok_or_else(||error("reinvestment matcher missing"))?,positive,reference,next_open,&configs[&symbol].identity).map_err(error)?;
            }
            if events.is_some() {
                let nav=wallet.equity().map_err(error)?;
                let mark=execution.tranches.reconcile(label,global.positions.as_ref().unwrap(),&scales,
                    initial_cash,wallet.cash(),nav).map_err(error)?;
                let gross=mark["gross_exposure_atoms"].as_str().and_then(|s|s.parse::<f64>().ok()).ok_or_else(||error("invalid tranche gross"))?;
                if gross>nav as f64*request.simulation.risk["max_gross_exposure"].as_f64().unwrap_or(0.) {
                    return Err(error("tranche gross exceeds risk limit"));
                }
                audit.push(mark);
            }
            global_rows.push(global);
            previous = label.clone();
            previous_nav = wallet.equity().map_err(error)?;
            Ok(())
        })?;
        if session_index == 0 || session_index + 1 == financial.len()
            || last_progress.elapsed() >= std::time::Duration::from_secs(1) {
            progress(json!({"stage":"backtester","phase":"cash_financial_sessions",
                "request_id":request.request_id,"sessions_completed":session_index+1,
                "session_total":financial.len(),"rows_processed":session_index+1,
                "last_heartbeat_at":chrono::Utc::now().to_rfc3339()}));
            last_progress = std::time::Instant::now();
        }
    }
    let terminal = matchers
        .iter()
        .map(|(symbol, matcher)| Ok((symbol.clone(), matcher.snapshot().map_err(error)?.reducer)))
        .collect::<Result<BTreeMap<_, _>, EngineRuntimeError>>()?;
    drop(matchers);
    sink.lock().map_err(error)?.commit_run().map_err(error)?;
    drop(sink);
    let (count, digest, retained) = publish_financial_artifact(
        &run_root,
        &sink_path,
        &context,
        run_id,
        &identity,
        manifest,
        request,
        materialization,
    )?;
    let RetainedCashArtifact::Full(artifact) = retained else {
        return Err(error("portfolio full artifact missing"));
    };
    let source = CashEventSink::open(&sink_path, RetentionMode::Full).map_err(error)?;
    let projection = crate::cash_financial_artifact_writer::write_cash_execution_projection(
        &source,
        &artifact.published_root,
        run_id,
        &identity.candidate_id,
        &manifest.seal.content_hash,
        &digest,
        Some(&artifact.artifact_file_sha256),
        false,
    )
    .map_err(error)?;
    let series = write_cash_valuation_series(
        &run_root,
        run_id,
        &identity.candidate_id,
        &request.request_id,
        &request.request_hash,
        &manifest.bundle_id,
        &manifest.seal.content_hash,
        valuation_model,
        true,
        global_rows.len() as u64,
        &global_rows,
    )
    .map_err(error)?;
    let fill_lineage = write_cash_fill_lineage(
        &artifact.published_root,
        run_id,
        &identity.candidate_id,
        &manifest.seal.content_hash,
        &artifact.artifact_file_sha256,
        &lineage,
    )
    .map_err(error)?;
    let validation = crate::result_validator::validate_cash_account_projection(
        configs[first_symbol].clone(),
        &context,
        &cost,
        &sink_path,
        &sources,
        &validation_rows,
        &lineage,
        &terminal[first_symbol],
        &manifest.seal.content_hash,
        &request.request_hash,
        &digest,
        capability["raw_price_source"]["source_identity"]
            .as_str()
            .unwrap_or_default(),
        &stock,
        false,
        request
            .simulation
            .account
            .dividend_settlement_policy
            .as_ref(),
        Some((&configs, &terminal, &global_rows, &bars_by_symbol)),
        Some(request),Some((manifest,bundle_root)), Some(&interest_schedule),
    )
    .map_err(error)?;
    let positions = global_rows
        .last()
        .and_then(|row| row.positions.clone())
        .ok_or_else(|| error("portfolio terminal positions missing"))?;
    let attribution = reporting::attribution(&source, &global_rows, initial_cash)?;
    let reinvestment_summary = reinvestments.summary();
    let mut portfolio_metadata = json!({"opening_reference_session":opening_reference_session,"account_scope":"shared_candidate_wallet","dividend_reinvestment":reinvestment_summary,"instrument_policies":policies,"holdings":positions,"rebalance_audit":audit,"execution_timing":timing,"timing_assumption":timing_assumption,"asset_contribution_rows":attribution["asset_contribution_rows"],"asset_contribution_summary":attribution["asset_contribution_summary"],"attribution_source":attribution["attribution_source"]});
    if margin {portfolio_metadata["stock_margin_policy"]=capability["stock_margin_policy"].clone();portfolio_metadata["stock_margin"]=wallet.stock_margin_snapshot().map_err(error)?.ok_or_else(||error("stock margin snapshot missing"))?;portfolio_metadata["account_model"]=json!("stock_margin_quantity");}
    let performance = scheduled_actions::write_performance(
        request,
        manifest,
        &identity,
        &scales,
        initial_cash,
        &sources,
        &global_rows,
        &run_root,
        &validation,
        &series.artifact_file_sha256,
        &lineage,
        Some(
            stock
                .values()
                .filter(|row| {
                    row.scope == "execution_parent"
                        && row.session_label >= window.start
                        && row.session_label <= window.end
                        && row.dividends.is_some_and(|value| value > 0.0)
                })
                .count(),
        ),
        Some(&portfolio_metadata),
        Some(bundle_root),
    )?;
    let first = lineage.first();
    let status = if first.is_some() { "filled" } else { "no_trade" };
    let terminal_open = terminal.values().any(|state| state.position.quantity != 0)
        || symbols.iter().any(|s|execution.tranches.holds(s));
    let mut result = json!({"cash_performance":performance,"cash_native_validation":validation,
        "cash_runtime":{"status":status,"reason":if first.is_none() { Some("zero_fills") } else { None },"model":{"key":"cash_quantity.v230"},"account_scope":"shared_candidate_wallet","execution_timing":timing,"timing_assumption":timing_assumption,"rebalance_audit":audit,"financial_event_count":count,"financial_digest":digest,"execution_projection":projection},
        "cash_ledger_result":{"schema_version":"cash_ledger_result.v2","result_type":"cash_ledger_only","candidate_id":identity.candidate_id,"request_id":request.request_id,"request_hash":request.request_hash,"source_bundle_id":manifest.bundle_id,"source_content_hash":manifest.seal.content_hash,"status":status,"currency":identity.base_currency,"account_scope":"shared_candidate_wallet","starting_cash_atoms":initial_cash.to_string(),"cash_atoms":wallet.cash().to_string(),"receivable_atoms":wallet.receivable().map_err(error)?.to_string(),"nav_atoms":wallet.equity().map_err(error)?.to_string(),"positions":positions,"execution_source_row_id":first.map(|x| &x.execution_source_row_id),"destination_row_id":first.map(|x| &x.destination_row_id),"prior_capacity_source_row_id":first.map(|x| &x.prior_capacity_source_row_id),"prior_capacity_source_identity":first.map(|x| &x.prior_capacity_source_identity),"performance_claims":false,"trade_summary":projection["trade_summary"],"artifacts":{"financial_events":{"schema_version":artifact.schema_version,"path":artifact.artifact_path,"manifest_path":artifact.published_root.join("cash_financial_events.v1.manifest.json"),"sha256":artifact.artifact_file_sha256,"row_count":artifact.row_count},"execution_projection":projection["artifact"],"fill_lineage":{"schema_version":fill_lineage.schema_version,"path":fill_lineage.path,"manifest_path":fill_lineage.manifest_path,"sha256":fill_lineage.artifact_file_sha256,"manifest_sha256":fill_lineage.manifest_sha256,"row_count":fill_lineage.row_count,"financial_artifact_sha256":fill_lineage.financial_artifact_sha256}}},
        "cash_valuation_result":{"schema_version":"cash_valuation_result.v1","result_type":"cash_valuation","candidate_id":identity.candidate_id,"request_id":request.request_id,"request_hash":request.request_hash,"source_bundle_id":manifest.bundle_id,"source_content_hash":manifest.seal.content_hash,"currency":identity.base_currency,"account_scope":"shared_candidate_wallet","valuation_model_id":valuation_model,"nav_status":"available","series_complete":true,"expected_mark_count":global_rows.len().to_string(),"observed_mark_count":global_rows.len().to_string(),"window_start":window.start,"window_end":window.end,"final_nav_atoms":wallet.equity().map_err(error)?.to_string(),"terminal_position_open":terminal_open,"terminal_liquidation":false,"performance_claims":false,"total_return_status":"unavailable","unavailable_reason":null,"artifacts":{"valuation_series":{"schema_version":series.schema_version,"path":series.path,"manifest_path":series.manifest_path,"sha256":series.artifact_file_sha256,"manifest_sha256":series.manifest_sha256,"row_count":series.row_count.to_string()}}}});
    if margin {
        result["cash_ledger_result"]["account_model"]=json!("stock_margin_quantity");
        result["cash_ledger_result"]["stock_margin"]=wallet.stock_margin_snapshot().map_err(error)?.ok_or_else(||error("stock margin snapshot missing"))?;
        result["cash_ledger_result"]["stock_margin_policy"]=capability["stock_margin_policy"].clone();
        result["cash_runtime"]["model"]["key"]=json!("stock_margin_quantity.v230");
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn single_snapshot_rejects_wrong_identity_and_cancellation() {
        fn snapshot<'a>(canceled: &'a dyn Fn() -> bool) -> PortfolioEvidenceSnapshot<'a> {
            PortfolioEvidenceSnapshot {
                canceled, content_hash: "sealed".into(),
                collectors: BTreeMap::from([("QQQ".into(), CashEvidenceCollector {
                    target_symbol: "QQQ".into(), ..Default::default()
                })]), stock: BTreeMap::new(),
            }
        }
        assert!(snapshot(&|| false).into_single("other", "QQQ").is_err());
        assert!(snapshot(&|| false).into_single("sealed", "SPY").is_err());
        let mut multiple = snapshot(&|| false);
        multiple.collectors.insert("SPY".into(), CashEvidenceCollector {
            target_symbol: "SPY".into(), ..Default::default()
        });
        assert!(multiple.into_single("sealed", "QQQ").is_err());
        assert!(matches!(snapshot(&|| true).into_single("sealed", "QQQ"), Err(EngineRuntimeError::Canceled)));
        assert!(snapshot(&|| false).into_single("sealed", "QQQ").is_ok());
    }
    #[test]
    fn shared_wallet_mixed_dividend_policy_and_zero_target() {
        let cap = json!({"price_scale":2,"quantity_scale":0,"money_scale":2,"price_increment":1,"quantity_increment":1,"money_increment":1,
            "settlement_currency_source":{"instrument":"portfolio"},"stock_price_basis_policy":{"decision_basis":"raw","provider_quote_basis":"raw_tradable"},
            "corporate_actions":{"schema_version":"corporate_action_policy.v2","event_clock_policy":"ex_date_open_assumed","dividends":{"mode":"source_required","source":"same_provider"},"splits":{"mode":"verified_none","source":"same_provider"}},
            "instrument_policies":{"B":{"corporate_actions":{"schema_version":"corporate_action_policy.v2","event_clock_policy":"ex_date_open_assumed","dividends":{"mode":"not_modeled"},"splits":{"mode":"verified_none","source":"same_provider"}}}}});
        let scales = capability_scales(&cap).unwrap();
        let wallet = CashWallet::new(100_000, "USD".into(), &scales).unwrap();
        let mut matchers = BTreeMap::new();
        for symbol in ["A", "B"] {
            let identity = ReducerIdentity {
                execution_id: "e".into(),
                candidate_id: "c".into(),
                account_id: "a".into(),
                strategy_id: "s".into(),
                base_currency: "USD".into(),
                instrument: symbol.into(),
            };
            let mut matcher = ExecutionMatcher::new(ReducerConfig {
                scales: scales.clone(),
                initial_cash: 100_000,
                identity: identity.clone(),
            })
            .unwrap();
            matcher.attach_shared_account(wallet.clone(), None).unwrap();
            matcher
                .admit(ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
                    event_id: format!("{symbol}-submit"),
                    order_id: format!("{symbol}-buy"),
                    side: Side::Buy,
                    quantity: 2,
                    submitted_at: EventKey {
                        effective_time: 1,
                        sequence: wallet.next_sequence(),
                    },
                    activation: EventKey {
                        effective_time: 2,
                        sequence: wallet.next_sequence(),
                    },
                    reference: ReferenceQuote {
                        price: 10_000,
                        available_at: EventKey {
                            effective_time: 0,
                            sequence: 0,
                        },
                        identity: identity.clone(),
                    },
                    time_in_force: TimeInForce::IocMarket,
                })
                .unwrap();
            matcher
                .activate(MatchingEvent {
                    event_id: format!("{symbol}-fill"),
                    key: EventKey {
                        effective_time: 3,
                        sequence: wallet.next_sequence(),
                    },
                    raw_price: 10_000,
                    capacity: Some(PriorCompletedCapacity {
                        quantity: 100,
                        completed_at: EventKey {
                            effective_time: 0,
                            sequence: 0,
                        },
                        source_id: format!("{symbol}-prior"),
                        identity: identity.clone(),
                    }),
                    identity,
                })
                .unwrap();
            matcher
                .apply_mark(
                    &format!("{symbol}-mark"),
                    EventKey {
                        effective_time: 4,
                        sequence: wallet.next_sequence(),
                    },
                    Some(10_000),
                )
                .unwrap();
            matchers.insert(symbol.to_string(), matcher);
        }
        let bar = super::super::tests::mark_bar();
        let mut applied = std::collections::BTreeSet::new();
        for symbol in ["A", "B"] {
            let mut evidence = super::super::tests::mark_row(&bar);
            evidence.symbol = symbol.into();
            evidence.instrument_id = symbol.into();
            evidence.source_row_id = format!("{symbol}-dividend");
            let source = crate::market_data_kernel::StockBasisRow {
                source_row_id: evidence.source_row_id.clone(),
                symbol: symbol.into(),
                session_label: bar.session_label.clone(),
                scope: "execution_parent".into(),
                quote_open: 120.0,
                quote_high: 130.0,
                quote_low: 110.0,
                quote_close: 125.0,
                quote_volume: 1000.0,
                adj_close: None,
                dividends: if symbol == "A" { Some(0.5) } else { None },
                stock_splits: Some(0.0),
                source_basis: "raw_tradable".into(),
                basis_asof: bar.session_label.clone(),
            };
            let rows = BTreeMap::from([(source.source_row_id.clone(), source)]);
            let policy = effective(&cap, symbol).unwrap();
            super::super::super::cash_corporate_actions::validate_stock_action_sources(
                &rows, &policy,
            )
            .unwrap();
            apply_stock_actions(matchers.get_mut(symbol).unwrap(),&rows,&BTreeMap::new(),&mut applied,&evidence,std::slice::from_ref(&bar),&policy,Some(&json!({"schema_version":"dividend_settlement_policy.v2","kind":"receivable_only"}))).unwrap();
        }
        assert_eq!(wallet.cash(), 60_000);
        assert_eq!(wallet.receivable().unwrap(), 100);
        assert_eq!(wallet.equity().unwrap(), 100_100);
        assert_eq!(
            matchers["A"]
                .snapshot()
                .unwrap()
                .reducer
                .corporate_action_receivable_atoms,
            100
        );
        assert_eq!(
            matchers["B"]
                .snapshot()
                .unwrap()
                .reducer
                .corporate_action_receivable_atoms,
            0
        );
        let zero =
            super::super::super::position_decision::exact_allocation_weight(&json!(0)).unwrap();
        assert_eq!(
            crate::cash_execution_matcher::derive_quantity(
                100_000i128 * zero.numerator as i128,
                zero.denominator as i128,
                10_000,
                &scales
            )
            .unwrap(),
            0
        );
    }
}



// Validate the entire sealed evidence before calling this function. Only rows outside
// a windowed runtime's actual retained history span are excluded from binding.
fn bind_financial_parents(
    rows: &[CashEvidenceRow], bars: &[SourceBar], windowed: bool,
    sources: &mut BTreeMap<String, SourceBar>,
) -> Result<(), EngineRuntimeError> {
    let first = bars.first().ok_or_else(|| error("portfolio execution bars missing"))?;
    let last = bars.last().ok_or_else(|| error("portfolio execution bars missing"))?;
    let bar_map = bars.iter().map(|bar| ((bar.session_label.as_str(), bar.external_execution_sequence), bar)).collect::<BTreeMap<_, _>>();
    if bar_map.len() != bars.len() { return Err(error("portfolio duplicate execution parent")); }
    let mut matched = std::collections::BTreeSet::new();
    for row in rows {
        if windowed && (row.session_label < first.session_label || row.session_label > last.session_label) { continue; }
        let key = (row.session_label.as_str(), row.sequence);
        let bar = bar_map.get(&key).ok_or_else(|| error("portfolio financial evidence parent missing"))?;
        if !matched.insert(key) { return Err(error("portfolio duplicate financial evidence parent")); }
        if !cash_row_matches_source_bar(row, bar) { return Err(error("portfolio sealed raw parent differs")); }
        sources.insert(row.source_row_id.clone(), (*bar).clone());
    }
    if matched.len() != bars.len() { return Err(error("portfolio execution source parent missing")); }
    Ok(())
}

fn initialize_open_reference_marks(
    request_id: &str, reference_session: &str, first_open_ns: i64, symbols: &std::collections::BTreeSet<String>,
    rows: &BTreeMap<String, Vec<CashEvidenceRow>>, matchers: &mut BTreeMap<String, ExecutionMatcher>,
    validation_rows: &mut Vec<CashValuationSeriesRow>,
) -> Result<(), EngineRuntimeError> {
    for symbol in symbols {
        let matcher = matchers.get_mut(symbol).ok_or_else(|| error("initial reference matcher missing"))?;
        if matcher.snapshot().map_err(error)?.reducer.position.quantity != 0 {
            return Err(error("initial reference requires flat account"));
        }
        let row = rows[symbol].iter().find(|row| row.session_label == reference_session)
            .ok_or_else(|| error("initial completed reference missing"))?;
        if row.available_ns >= first_open_ns || row.event_ns >= first_open_ns {
            return Err(error("initial reference not completed before open"));
        }
        if let Some(reason) = apply_v3_valuation_mark(matcher, &format!("{request_id}::initial_reference"), row, &mut Vec::new(), validation_rows)? {
            return Err(error(reason));
        }
    }
    Ok(())
}

#[cfg(test)]
mod target_phase_tests {
    #[test]
    fn r2_saved_validator_operations_profile() {
        use crate::cash_quantity::{CashQuantityReducer, EventEnvelope, ReducerEvent};
        let Ok(path)=std::env::var("LO2CIN4BT_R2_SAVED_REQUEST") else{return;};
        let saved:Value=serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let request:EngineRequestV2=serde_json::from_value(saved["arguments"][0].clone()).unwrap();
        let manifest:MarketDataBundleV3=serde_json::from_value(saved["arguments"][1].clone()).unwrap();
        let capability=request.simulation.cash_quantity_capability.as_ref().unwrap();
        let scales=capability_scales(capability).unwrap();let cost=capability_cost(capability).unwrap();
        let initial_cash=request.simulation.account.starting_balance_atoms.as_ref().unwrap().parse::<i64>().unwrap();
        let wallet=CashWallet::new(initial_cash,capability["base_currency"].as_str().unwrap().into(),&scales).unwrap();
        wallet.enable_stock_margin(crate::stock_margin::StockMarginPolicy::parse(&capability["stock_margin_policy"]).unwrap()).unwrap();
        let mut replays=BTreeMap::new();let mut configs=BTreeMap::new();
        for symbol in &request.data_requirements.symbols {
            let config=ReducerConfig{scales:scales.clone(),initial_cash,identity:ReducerIdentity{execution_id:request.request_id.clone(),candidate_id:request.strategy.strategy_id.clone(),account_id:request.request_id.clone(),strategy_id:request.strategy.strategy_id.clone(),base_currency:wallet.currency.clone(),instrument:symbol.clone()}};
            let mut replay=CashQuantityReducer::new(config.clone()).unwrap();replay.attach_shared_account(wallet.clone(),None).unwrap();configs.insert(symbol.clone(),config);replays.insert(symbol.clone(),replay);
        }
        let mut context=matcher_context(&configs.values().next().unwrap().identity,initial_cash,&scales,&cost);context.source_key=format!("{}:{}",manifest.seal.content_hash,request.request_hash);context.account_state_key=format!("{}:{}:shared_candidate_wallet",request.request_id,initial_cash);
        let original=std::env::var("LO2CIN4BT_R2_SAVED_JOURNAL").unwrap();let temporary=tempfile::tempdir().unwrap();let copy=temporary.path().join("saved.sqlite3");std::fs::copy(original, &copy).unwrap();
        let sink=CashEventSink::open(&copy,RetentionMode::Full).unwrap();
        let began=std::time::Instant::now();let mut cursor=0;let mut count=0;let (mut read_s,mut verify_s,mut apply_s,mut snapshot_s)=(0.0,0.0,0.0,0.0);let mut last_projections=BTreeMap::new();
        loop {
            assert!(began.elapsed().as_secs()<120,"saved-validator diagnostic120s limit");
            let t=std::time::Instant::now();let page=sink.stream_full(cursor,1024).unwrap();let projections=sink.stream_display_projection(cursor,1024).unwrap();read_s+=t.elapsed().as_secs_f64();if page.is_empty(){break;}
            for stored in &page {
                let t=std::time::Instant::now();let event=crate::cash_event_sink::verify_canonical_event_payload(&stored.canonical_payload,&context).unwrap().event;verify_s+=t.elapsed().as_secs_f64();
                let symbol=event.instrument.as_ref().unwrap();let config=&configs[symbol];let replay=replays.get_mut(symbol).unwrap();
                let envelope=EventEnvelope{event_id:event.event_id.clone(),effective_time:event.effective_time_decimal.parse().unwrap(),sequence:event.sequence_decimal.parse().unwrap(),identity:config.identity.clone()};
                let number=|value:&str|value.parse::<i64>().unwrap();
                let reducer_event=match event.event_kind.as_str(){
                    "accepted_order"=>ReducerEvent::AcceptedOrder{envelope,order_id:event.order_id.clone().unwrap(),side:if event.side=="Buy"{Side::Buy}else{Side::Sell},requested_quantity:number(&event.quantity_decimal),cash_budget_limit_atoms:event.cash_budget_limit_atoms,order_metadata:event.order_metadata.clone()},
                    "fill"=>ReducerEvent::Fill{envelope,fill_id:event.fill_id.clone().unwrap(),order_id:event.order_id.clone().unwrap(),quantity:number(&event.quantity_decimal),price:number(&event.price_decimal),fee:number(&event.fee_decimal)},
                    "corporate_action"=>ReducerEvent::CorporateAction{envelope,action:event.corporate_action.clone().unwrap()},
                    "stock_borrow_fee"=>ReducerEvent::StockBorrowFee{envelope,source:event.stock_borrow.clone().unwrap(),quantity:number(&event.quantity_decimal),price:number(&event.price_decimal),fee:number(&event.fee_decimal)},
                    "mark"=>ReducerEvent::Mark{envelope,price:Some(number(&event.price_decimal))},
                    "cancel_requested"|"cancel_acknowledged"=>crate::result_validator::cash_cancel_replay_event(&event,envelope,replay).unwrap(),
                    other=>panic!("unexpected saved event {other}"),
                };
                let t=std::time::Instant::now();replay.apply(reducer_event).unwrap();apply_s+=t.elapsed().as_secs_f64();
                if event.event_kind=="mark" {let t=std::time::Instant::now();for _ in 0..2 {std::hint::black_box(replay.snapshot());}snapshot_s+=t.elapsed().as_secs_f64();}
                count+=1;
            }
            for (_,_,projection) in projections {if let Some(p)=projection {if p["event_kind"]=="mark" {last_projections.insert(p["instrument"].as_str().unwrap().to_string(),p);}}}
            cursor=page.last().unwrap().cursor;
            if count%5120==0 {println!("SAVED_VALIDATOR_PROGRESS events={count} elapsed={:.3}",began.elapsed().as_secs_f64());}
        }
        assert_eq!(count,50143);
        for (symbol,replay) in &replays {let state=replay.snapshot();let expected=&last_projections[symbol];assert_eq!(state.position.quantity.to_string(),expected["position_quantity_atoms"].as_str().unwrap());assert_eq!(state.position.gross_basis.to_string(),expected["position_basis_atoms"].as_str().unwrap());assert_eq!(state.position.realized.to_string(),expected["realized_pnl_atoms"].as_str().unwrap());assert_eq!(state.cash.to_string(),expected["cash_atoms"].as_str().unwrap());}
        println!("SAVED_VALIDATOR_PROFILE {}",serde_json::json!({"canonical_events":count,"ledger_record_count":51572,"financial_jobs":0,"full_source_or_terminal_validation_claimed":false,"page_projection_read_seconds":read_s,"canonical_verify_seconds":verify_s,"reducer_apply_seconds":apply_s,"two_snapshots_per_mark_seconds":snapshot_s,"total_seconds":began.elapsed().as_secs_f64(),"actual_saved_terminal_projection_fields_match":true}));
    }
    #[test]
    fn r2_saved_sparse_source_rank_and_physical_finance_views() {
        let Ok(path)=std::env::var("LO2CIN4BT_R2_SAVED_REQUEST") else { return; };
        let saved:Value=serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let request:EngineRequestV2=serde_json::from_value(saved["arguments"][0].clone()).unwrap();
        let manifest:MarketDataBundleV3=serde_json::from_value(saved["arguments"][1].clone()).unwrap();
        let root=saved["keywords"]["market_data_bundle_root"].as_str().unwrap();
        let bundle=RuntimeMarketDataBundle::from_v3(&request,&manifest,root).unwrap();
        assert_eq!(bundle.row_count,2293);assert_eq!(bundle.session_windows.len(),2293);
        let close=read_bundle_table(&bundle,"close").unwrap();
        assert_eq!(close.column("XLC").unwrap().f64().unwrap().iter().flatten().filter(|price|price.is_nan()).count(),253);
        let physical=evaluation_bundle(&request,&bundle).unwrap();
        assert_eq!(physical.row_count,2040);assert_eq!(physical.session_windows.len(),2040);
        let mut prepared=prepare_runtime_streams(&request,&physical).unwrap();
        assert!(prepared.execution_bars_by_symbol.values().all(|bars|bars.len()==2040));
        let mut collector=CashEvidenceCollector{target_symbol:"XLC".into(),..Default::default()};
        replay_market_data_bundle_v3_with_consumer(MarketDataBundleV3ReplayInput{manifest:manifest.clone(),bundle_root:root.into(),batch_rows:1024},&mut collector).unwrap();
        let bars=prepared.execution_bars_by_symbol.get_mut("XLC").unwrap();
        assert_eq!(bars[0].external_execution_sequence,253);
        let clocks=bars.iter().map(|bar|(bar.event_timestamp.clone(),bar.available_timestamp.clone())).collect::<Vec<_>>();
        bind_stock_margin_bar_ordinals("XLC",bars,&collector.rows).unwrap();
        assert_eq!(bars[0].external_execution_sequence,0);assert_eq!(bars.last().unwrap().external_execution_sequence,2039);
        assert_eq!(clocks,bars.iter().map(|bar|(bar.event_timestamp.clone(),bar.available_timestamp.clone())).collect::<Vec<_>>());
        assert!(collector.rows.iter().zip(bars.iter()).all(|(row,bar)|cash_row_matches_source_bar(row,bar)));
        let mut wrong=collector.rows.clone();wrong[0].available_ns+=1;assert!(bind_stock_margin_bar_ordinals("XLC",bars,&wrong).is_err());
        let mut duplicate=collector.rows.clone();duplicate.push(duplicate[0].clone());assert!(bind_stock_margin_bar_ordinals("XLC",bars,&duplicate).is_err());
        let evaluation=super::super::super::rank_signal_execution::daily_rank_evaluation_data(std::slice::from_ref(&request),&[&bundle]).unwrap();
        assert_eq!(evaluation.dates.len(),2040);
        let column=bundle.symbols.iter().position(|symbol|symbol=="XLC").unwrap();
        assert!(evaluation.candidates[0].score[column].is_nan());
        let candidate=&evaluation.candidates[0];
        let selected=crate::selection::run_rank_selection(crate::selection::RankSelectionInput {rows:evaluation.dates.len(),cols:bundle.symbols.len(),eligible:candidate.eligible.clone(),score:candidate.score.clone(),ascending:candidate.ascending,sizing:candidate.sizing.clone(),top_n:candidate.top_n,short_bottom_n:candidate.short_bottom_n,long_gross_exposure:candidate.long_gross_exposure,short_gross_exposure:candidate.short_gross_exposure,position_limit:candidate.position_limit}).unwrap();
        assert_eq!(selected.target_weights[column],0.0);
        // A missing finance price must fail both physical admission and rank reader.
        let mut invalid=bundle.clone();let mut frame=close.clone();let mut values=frame.column("XLC").unwrap().f64().unwrap().iter().flatten().collect::<Vec<_>>();values[253]=f64::NAN;
        frame.with_column(ArrowColumn::from_values("XLC",values)).unwrap();invalid.tables.get_mut("close").unwrap().frame=Some(frame);
        assert!(super::super::super::rank_signal_execution::daily_rank_evaluation_data(std::slice::from_ref(&request),&[&invalid]).is_err());
        assert!(prepare_runtime_streams(&request,&evaluation_bundle(&request,&invalid).unwrap()).is_err());
        println!("saved seal: 11 extra pre-finance windows projected; 253 unavailable XLC history rows; 2040 complete physical sessions; financial NaN rejected");
    }
    #[test]
    fn r2_rank_next_open_explicit_timing_and_source_clock() {
        assert!(super::stock_rank_next_open_timing(&serde_json::json!({"timing":"signal_close_for_next_bar","price":"next_open"})));
        assert!(!super::stock_rank_next_open_timing(&serde_json::json!({"timing":"signal_close_for_current_bar","price":"close"})));
        assert!(!super::stock_rank_next_open_timing(&serde_json::json!({"timing":"signal_close_for_next_bar","price":"close"})));
        let (scales,_,configs,_,rows,_)=fixtures(1200,9000,2000,1800);
        let wallet=CashWallet::new(10_000,"USD".into(),&scales).unwrap();
        let mut matchers=BTreeMap::new();
        for (symbol,config) in &configs {
            let mut matcher=ExecutionMatcher::new(config.clone()).unwrap();
            matcher.attach_shared_account(wallet.clone(),None).unwrap();matchers.insert(symbol.clone(),matcher);
        }
        let symbols=configs.keys().cloned().collect();
        let fill_open=parse_utc_nanos("2024-07-03T13:30:00Z").unwrap();
        let mut late=rows.clone();late.get_mut("A").unwrap()[0].available_ns=fill_open;
        assert!(initialize_open_reference_marks("late","2024-07-02",fill_open,&symbols,&late,&mut matchers,&mut Vec::new()).is_err());
        let mut validation=Vec::new();
        initialize_open_reference_marks("prior-close","2024-07-02",fill_open,&symbols,&rows,&mut matchers,&mut validation).unwrap();
        assert!(validation.iter().all(|row| row.available_time_ns.parse::<i64>().unwrap()<fill_open && row.mark_price_atoms=="1000"));
    }
    use super::*;
    fn request() -> EngineRequestV2 {
        let fixture:Value=serde_json::from_str(include_str!("../../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json")).unwrap();
        serde_json::from_value(fixture["requests"][0].clone()).unwrap()
    }
    type CashFixtures = (ScaleSpec, CashWallet, BTreeMap<String, ReducerConfig>,
        BTreeMap<String, ExecutionMatcher>, BTreeMap<String, Vec<CashEvidenceRow>>,
        BTreeMap<String, SourceBar>);
    fn fixtures(a_open:i64,a_close:i64,b_open:i64,b_close:i64) -> CashFixtures {
        let scales=ScaleSpec {price_scale:2,quantity_scale:0,money_scale:2,price_increment:1,quantity_increment:1,money_increment:1};
        let wallet=CashWallet::new(10_000,"USD".into(),&scales).unwrap();
        let mut configs=BTreeMap::new();let mut matchers=BTreeMap::new();let mut rows=BTreeMap::new();let mut sources=BTreeMap::new();
        for (symbol,open,close) in [("A",a_open,a_close),("B",b_open,b_close)] {
            let config=ReducerConfig {scales:scales.clone(),initial_cash:10_000,identity:ReducerIdentity {execution_id:"e".into(),candidate_id:"c".into(),account_id:"a".into(),strategy_id:"s".into(),base_currency:"USD".into(),instrument:symbol.into()}};
            let mut matcher=ExecutionMatcher::new(config.clone()).unwrap();matcher.attach_shared_account(wallet.clone(),None).unwrap();
            let mut history=Vec::new();
            for (date,o,c,seq) in [("2024-07-02",1000,1000,1),("2024-07-03",open,close,2)] {
                let mut bar=super::super::tests::mark_bar();bar.session_label=date.into();
                bar.bar_open_timestamp=format!("{date}T13:30:00Z");bar.event_timestamp=format!("{date}T17:00:00Z");bar.available_timestamp=bar.event_timestamp.clone();bar.external_execution_sequence=seq;
                bar.open=o as f64/100.0;bar.close=c as f64/100.0;
                let mut row=super::super::tests::mark_row(&bar);row.source_row_id=format!("{symbol}-{date}");row.symbol=symbol.into();row.instrument_id=symbol.into();
                row.open_price=o;row.close_price=c;row.price_scale=2;row.quantity_scale=0;row.money_scale=2;
                row.capacity=100;row.capacity_source_row_id=format!("{symbol}-2024-07-02");row.capacity_source_identity="numeric-fixture".into();
                row.capacity_completed_ns=parse_utc_nanos("2024-07-02T17:00:00Z").unwrap();
                sources.insert(row.source_row_id.clone(),bar);history.push(row);
            }
            configs.insert(symbol.into(),config);matchers.insert(symbol.into(),matcher);rows.insert(symbol.into(),history);
        }
        let matcher=matchers.get_mut("A").unwrap();let identity=configs["A"].identity.clone();
        let prior=parse_utc_nanos("2024-07-02T16:00:00Z").unwrap();
        matcher.admit(ExplicitOrderIntent {cash_budget_limit_atoms:None,order_metadata:None,event_id:"seed-submit".into(),order_id:"seed".into(),side:Side::Buy,quantity:10,
            submitted_at:EventKey{effective_time:prior,sequence:wallet.next_sequence()},activation:EventKey{effective_time:prior+1,sequence:wallet.next_sequence()},
            reference:ReferenceQuote{price:1000,available_at:EventKey{effective_time:prior-1,sequence:0},identity:identity.clone()},time_in_force:TimeInForce::IocMarket}).unwrap();
        matcher.activate(MatchingEvent {event_id:"seed-fill".into(),key:EventKey{effective_time:prior+2,sequence:wallet.next_sequence()},raw_price:1000,
            capacity:Some(PriorCompletedCapacity{quantity:100,completed_at:EventKey{effective_time:prior-1,sequence:0},source_id:"seed-prior".into(),identity:identity.clone()}),identity}).unwrap();
        for symbol in ["A","B"] {matchers.get_mut(symbol).unwrap().apply_mark(&format!("seed-mark-{symbol}"),EventKey{effective_time:prior+3,sequence:wallet.next_sequence()},Some(1000)).unwrap();}
        (scales,wallet,configs,matchers,rows,sources)
    }
    fn target(phase:Phase,previous:bool,symbol:&str) -> cash_sources::CashSessionIntent {
        cash_sources::cash_intent(phase, previous, BTreeMap::from([(symbol.into(),json!(1))]), "numeric-target", json!({}))
    }

    #[test]
    fn sqlite_second_leg_failure_rolls_back_cash_basket_and_allows_retry() {
        assert_sqlite_second_leg_rollback(false);
    }

    #[test]
    fn sqlite_second_leg_failure_rolls_back_inside_run_and_replays_committed_retry() {
        assert_sqlite_second_leg_rollback(true);
    }

    fn assert_sqlite_second_leg_rollback(nested: bool) {
        use crate::cash_quantity::{CashQuantityReducer, EventEnvelope, ReducerEvent};
        use crate::cash_quantity::cash_event_sink::{CanonicalEventDigest, verify_canonical_event_payload};

        const FAULT_ID: &str = "test-second-leg-fault";
        let (scales, _, configs, _, _, _) = fixtures(1000, 1000, 1000, 1000);
        let wallet = CashWallet::new(10_000, "USD".into(), &scales).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("basket.sqlite");
        let sink = Arc::new(Mutex::new(CashEventSink::open(&path, RetentionMode::Full).unwrap()));
        let reader = rusqlite::Connection::open(&path).unwrap();
        let mut matchers = BTreeMap::new();
        for (symbol, config) in &configs {
            let mut matcher = ExecutionMatcher::new(config.clone()).unwrap();
            matcher.attach_shared_account(wallet.clone(), Some(sink.clone())).unwrap();
            matchers.insert(symbol.clone(), matcher);
        }
        let snapshots = |map: &BTreeMap<String, ExecutionMatcher>| {
            map.values().map(|m| m.snapshot().unwrap()).collect::<Vec<_>>()
        };
        let count = || reader.query_row("SELECT count(*) FROM cash_financial_event_v1", [], |row| {
            row.get::<_, i64>(0)
        }).unwrap();
        let posting_count = || reader.query_row(
            "SELECT count(*) FROM unified_posting_batches", [], |row| row.get::<_, i64>(0)
        ).unwrap();
        let before = snapshots(&matchers);
        let before_sink = sink.lock().unwrap().snapshot();
        let before_rows = count();
        let before_sequence = wallet.next_sequence();
        let before_postings = posting_count();
        reader.execute_batch(
            "CREATE TRIGGER fail_second BEFORE INSERT ON unified_posting_batches
             WHEN NEW.operation_key LIKE '%:event:B-match::fill::%'
               AND EXISTS (SELECT 1 FROM cash_financial_event_v1 WHERE domain_key='test-second-leg-fault')
             BEGIN SELECT RAISE(ABORT, 'injected second leg'); END;"
        ).unwrap();
        if nested {
            sink.lock().unwrap().begin_run().unwrap();
        }
        let trade = |all: &mut BTreeMap<String, ExecutionMatcher>, inject| {
            for (symbol, time) in [("A", 2), ("B", 5)] {
                let identity = ReducerIdentity {
                    execution_id: "e".into(), candidate_id: "c".into(), account_id: "a".into(),
                    strategy_id: "s".into(), base_currency: "USD".into(), instrument: symbol.into(),
                };
                let matcher = all.get_mut(symbol).unwrap();
                let order_id = format!("{symbol}-order");
                matcher.admit(ExplicitOrderIntent {
                    event_id: format!("{symbol}-submit"), order_id, side: Side::Buy, quantity: 1,
                    submitted_at: EventKey { effective_time: time, sequence: wallet.next_sequence() },
                    activation: EventKey { effective_time: time + 1, sequence: wallet.next_sequence() },
                    reference: ReferenceQuote {
                        price: 1000, available_at: EventKey { effective_time: 1, sequence: 0 },
                        identity: identity.clone(),
                    },
                    time_in_force: TimeInForce::IocMarket,
                    cash_budget_limit_atoms: None, order_metadata: None,
                }).map_err(error)?;
                if inject && symbol == "B" {
                    // The sentinel is written in the same savepoint. SQLite rolls it
                    // back with the first leg, so a second connection need not write.
                    assert_eq!(wallet.cash(), 9_000, "the first leg must have filled");
                    sink.lock().unwrap().append_identity(FAULT_ID, FAULT_ID, "armed").map_err(error)?;
                }
                let fill = matcher.activate(MatchingEvent {
                    event_id: format!("{symbol}-match"),
                    key: EventKey { effective_time: time + 2, sequence: wallet.next_sequence() },
                    raw_price: 1000,
                    capacity: Some(PriorCompletedCapacity {
                        quantity: 1, completed_at: EventKey { effective_time: 1, sequence: 0 },
                        source_id: format!("{symbol}-prior"), identity: identity.clone(),
                    }), identity,
                }).map_err(error)?;
                assert_eq!(fill.fills.len(), 1);
                assert_eq!(count(), before_rows, "uncommitted legs must be invisible");
            }
            Ok(())
        };
        let failed = with_cash_basket(&mut matchers, &wallet, &sink, "2024-07-03", |all| trade(all, true));
        assert!(matches!(&failed, Err(EngineRuntimeError::Accounting(message))
            if message.contains("B-match::fill::") && message.contains("sqlite")), "{failed:?}");
        assert_eq!(snapshots(&matchers), before);
        assert_eq!(wallet.cash(), 10_000);
        assert_eq!(wallet.equity().unwrap(), 10_000);
        assert_eq!(wallet.reserved().unwrap(), 0);
        assert_eq!(wallet.next_sequence(), before_sequence);
        {
            let writer = sink.lock().unwrap();
            assert_eq!(writer.snapshot(), before_sink);
            assert_eq!(writer.persistent_rows().unwrap(), u64::try_from(before_rows).unwrap());
            assert!(!writer.identity_known(FAULT_ID, FAULT_ID).unwrap());
            writer.validate_posting_ownership().unwrap();
            assert!(!writer.basket_active());
            if nested {
                assert!(writer.begin_run().unwrap_err().to_string().contains("already_active"));
            }
        }
        assert_eq!(count(), before_rows);
        assert_eq!(posting_count(), before_postings);
        with_cash_basket(&mut matchers, &wallet, &sink, "2024-07-03", |all| trade(all, false)).unwrap();
        assert_eq!(wallet.cash(), 8_000);
        assert!(wallet.equity().is_err(), "unmarked positions must not have a market NAV");
        assert_eq!(snapshots(&matchers).iter().map(|s| s.reducer.position.quantity).sum::<i64>(), 2);
        assert_eq!(posting_count(), if nested { before_postings } else { 2 });
        for (symbol, matcher) in matchers.iter_mut() {
            matcher.apply_mark(&format!("{symbol}-first-mark"), EventKey {
                effective_time: 8, sequence: wallet.next_sequence(),
            }, Some(1000)).unwrap();
        }
        assert_eq!(wallet.equity().unwrap(), 10_000);
        if nested {
            assert_eq!(count(), before_rows, "the retry remains private until commit_run");
            assert_eq!(posting_count(), before_postings);
            sink.lock().unwrap().commit_run().unwrap();
        }
        for (kind, expected) in [("event", 6), ("fill", 2), ("identity", 4)] {
            let actual = reader.query_row(
                "SELECT count(*) FROM cash_financial_event_v1 WHERE record_kind=?1",
                [kind], |row| row.get::<_, i64>(0)
            ).unwrap();
            assert_eq!(actual, expected, "persisted record kind {kind}");
        }
        assert_eq!(count(), 12);
        assert_eq!(posting_count(), 4);
        assert_eq!(reader.query_row("PRAGMA quick_check", [], |row| row.get::<_, String>(0)).unwrap(), "ok");

        let replay_wallet = CashWallet::new(10_000, "USD".into(), &scales).unwrap();
        let mut replays = BTreeMap::new();
        for (symbol, config) in &configs {
            let mut reducer = CashQuantityReducer::new(config.clone()).unwrap();
            reducer.attach_shared_account(replay_wallet.clone(), None).unwrap();
            replays.insert(symbol.as_str(), reducer);
        }
        let writer = sink.lock().unwrap();
        writer.validate_posting_ownership().unwrap();
        let rows = writer.stream_full(0, 16).unwrap();
        assert_eq!(rows.len(), 6);
        let mut digest = CanonicalEventDigest::new(writer.context()).unwrap();
        for row in rows {
            let verified = verify_canonical_event_payload(&row.canonical_payload, writer.context()).unwrap();
            let event = verified.event;
            assert_eq!(event.event_id, row.event_id);
            assert_eq!(event.sequence_decimal, row.sequence_decimal);
            digest.append_event(&verified.canonical_bytes, &event.event_id).unwrap();
            let symbol = event.instrument.as_deref().unwrap();
            let envelope = EventEnvelope {
                event_id: event.event_id.clone(),
                effective_time: event.effective_time_decimal.parse().unwrap(),
                sequence: event.sequence_decimal.parse().unwrap(),
                identity: configs[symbol].identity.clone(),
            };
            let number = |text: &str| text.parse::<i64>().unwrap();
            let action = match event.event_kind.as_str() {
                "accepted_order" => ReducerEvent::AcceptedOrder {
                    envelope, order_id: event.order_id.clone().unwrap(), side: Side::Buy,
                    requested_quantity: number(&event.quantity_decimal),
                    cash_budget_limit_atoms: None, order_metadata: None,
                },
                "fill" => ReducerEvent::Fill {
                    envelope, order_id: event.order_id.clone().unwrap(),
                    fill_id: event.fill_id.clone().unwrap(),
                    quantity: number(&event.quantity_decimal), price: number(&event.price_decimal),
                    fee: number(&event.fee_decimal),
                },
                "mark" => ReducerEvent::Mark { envelope, price: Some(number(&event.price_decimal)) },
                kind => panic!("unexpected cash event: {kind}"),
            };
            let (_, postings) = replays.get_mut(symbol).unwrap().apply_with_postings(action).unwrap();
            writer.verify_postings(&event, postings.as_ref(), event.event_kind != "accepted_order").unwrap();
        }
        assert_eq!(digest.finish(), writer.snapshot().ordered_digest);
        drop(writer); // matcher snapshots also acquire the sink lock
        assert_eq!(replay_wallet.cash(), wallet.cash());
        assert_eq!(replay_wallet.equity().unwrap(), wallet.equity().unwrap());
        for (symbol, replay) in replays {
            assert_eq!(replay.position(), matchers[symbol].snapshot().unwrap().reducer.position);
        }
    }

    #[test]
    fn windowed_source_binding_rejects_missing_or_tampered_in_span() {
        let (_, _, _, _, rows, original) = fixtures(1200, 1500, 2000, 1800);
        let mut evidence = rows["A"].clone();
        let bars = evidence.iter().map(|row| original[&row.source_row_id].clone()).collect::<Vec<_>>();
        let mut future = evidence[1].clone();
        future.session_label = "2024-07-04".into(); future.sequence += 1; future.source_row_id = "future-row".into();
        evidence.push(future.clone());
        let mut bound = BTreeMap::new();
        bind_financial_parents(&evidence, &bars, true, &mut bound).unwrap();
        assert_eq!(bound.len(), bars.len());
        assert!(!bound.contains_key(&future.source_row_id));
        assert!(bind_financial_parents(&evidence, &bars, false, &mut BTreeMap::new()).is_err());
        let mut missing = evidence.clone(); missing.remove(0);
        assert!(bind_financial_parents(&missing, &bars, true, &mut BTreeMap::new()).is_err());
        let mut tampered = evidence.clone(); tampered[0].available_ns += 1;
        assert!(bind_financial_parents(&tampered, &bars, true, &mut BTreeMap::new()).is_err());
        let mut wrong_seq = evidence.clone(); wrong_seq[0].sequence += 99;
        assert!(bind_financial_parents(&wrong_seq, &bars, true, &mut BTreeMap::new()).is_err());
    }

    #[test]
    fn static_close_accepts_completed_prior_at_open_boundary_only() {
        let (scales,_,configs,matchers,mut rows,mut sources)=fixtures(1200,1500,2000,1800);
        let prepared=parse_utc_nanos("2024-07-03T13:30:00Z").unwrap();
        for symbol in ["A","B"] {
            let reference=&mut rows.get_mut(symbol).unwrap()[0];reference.event_ns=prepared;reference.available_ns=prepared;
            let raw=sources.get_mut(&reference.source_row_id).unwrap();raw.event_timestamp="2024-07-03T13:30:00Z".into();raw.available_timestamp=raw.event_timestamp.clone();
        }
        let symbols=configs.keys().cloned().collect();
        let mut intent=target(Phase::Close,true,"B");intent.schedule.reason="calendar.first_session".into();
        assert!(freeze_plan(None, &intent,"2024-07-03","2024-07-02",10_000,&symbols,&scales,&rows,&sources,&matchers,&mut Vec::new()).is_ok());
        let mut late=rows.clone();late.get_mut("B").unwrap()[0].available_ns=prepared+1;
        assert!(freeze_plan(None, &intent,"2024-07-03","2024-07-02",10_000,&symbols,&scales,&late,&sources,&matchers,&mut Vec::new()).is_err());
        let mut same=rows.clone();for history in same.values_mut(){history[0].session_label="2024-07-03".into();}
        assert!(freeze_plan(None, &intent,"2024-07-03","2024-07-03",10_000,&symbols,&scales,&same,&sources,&matchers,&mut Vec::new()).is_err());
        intent.phase=Phase::Open;
        assert!(freeze_plan(None, &intent,"2024-07-03","2024-07-02",10_000,&symbols,&scales,&rows,&sources,&matchers,&mut Vec::new()).is_err());
    }
    #[test]
    fn r1_initial_open_requires_causal_completed_reference_marks() {
        let (scales,_,configs,_,rows,sources)=fixtures(1200,9000,2000,1800);
        let make_flat=|| {
            let wallet=CashWallet::new(10_000,"USD".into(),&scales).unwrap();
            let mut matchers=BTreeMap::new();
            for (symbol,config) in &configs {
                let mut matcher=ExecutionMatcher::new(config.clone()).unwrap();
                matcher.attach_shared_account(wallet.clone(),None).unwrap();matchers.insert(symbol.clone(),matcher);
            }
            (wallet,matchers)
        };
        let symbols=configs.keys().cloned().collect::<std::collections::BTreeSet<_>>();
        let intent=target(Phase::Open,true,"B");
        let (wallet,mut unmarked)=make_flat();
        let plan=freeze_plan(None, &intent,"2024-07-03","2024-07-02",10_000,&symbols,&scales,&rows,&sources,&unmarked,&mut Vec::new()).unwrap();
        execute_plan(None,&request(),"2024-07-03",plan,intent.phase,true,false,&rows,&sources,&configs,&mut unmarked,&wallet,&mut Vec::new(),&mut Vec::new()).unwrap();
        assert_eq!(wallet.equity(),Err(crate::cash_quantity::ReducerError::InvalidValue("wallet_required_mark_unavailable")));
        assert_eq!(apply_v3_valuation_mark(unmarked.get_mut("A").unwrap(),"uninitialized",&rows["A"][1],&mut Vec::new(),&mut Vec::new()).unwrap(),Some("wallet_required_mark_unavailable"));
        let (wallet,mut marked)=make_flat();let mut validation=Vec::new();
        let open_ns=parse_utc_nanos("2024-07-03T13:30:00Z").unwrap();
        let mut late_rows=rows.clone();late_rows.get_mut("A").unwrap()[0].available_ns=open_ns;
        assert!(initialize_open_reference_marks("late","2024-07-02",open_ns,&symbols,&late_rows,&mut marked,&mut Vec::new()).is_err());
        initialize_open_reference_marks("initialized","2024-07-02",open_ns,&symbols,&rows,&mut marked,&mut validation).unwrap();
        assert!(validation.iter().all(|row| row.available_time_ns.parse::<i64>().unwrap()<open_ns && row.mark_price_atoms=="1000"));
        assert_eq!(wallet.equity().unwrap(),10_000);
        let plan=freeze_plan(None, &intent,"2024-07-03","2024-07-02",10_000,&symbols,&scales,&rows,&sources,&marked,&mut Vec::new()).unwrap();
        assert_eq!(plan.iter().find(|row|row.0=="B").unwrap().1,10);
        execute_plan(None,&request(),"2024-07-03",plan,intent.phase,true,false,&rows,&sources,&configs,&mut marked,&wallet,&mut Vec::new(),&mut Vec::new()).unwrap();
        assert_eq!(marked["B"].snapshot().unwrap().reducer.position.quantity,5);
        assert_eq!(wallet.equity().unwrap(),5_000); // prior completed close, never today's open/close used as a missing mark.
        for symbol in &symbols {assert_eq!(apply_v3_valuation_mark(marked.get_mut(symbol).unwrap(),"close",&rows[symbol][1],&mut Vec::new(),&mut validation).unwrap(),None);}
        assert_eq!(wallet.equity().unwrap(),9_000); // five B at actual completed close 1800.
    }
    #[test]
    fn r1_completed_close_targets_preserve_earned_return_and_shared_cash() {
        let unready=crate::selection::run_rank_selection(crate::selection::RankSelectionInput {rows:1,cols:2,eligible:vec![false,false],score:vec![f64::NAN,f64::NAN],ascending:false,sizing:Default::default(),top_n:1,short_bottom_n:0,long_gross_exposure:1.0,short_gross_exposure:0.0,position_limit:1.0}).unwrap();
        assert_eq!(unready.target_weights,vec![0.0,0.0]);
        let (scales,wallet,configs,mut matchers,rows,sources)=fixtures(2000,2000,500,500);
        let mut validation=Vec::new();
        for symbol in ["A","B"] {apply_v3_valuation_mark(matchers.get_mut(symbol).unwrap(),"pretrade",&rows[symbol][1],&mut Vec::new(),&mut validation).unwrap();}
        assert_eq!(wallet.equity().unwrap(),20_000);
        let mut audit=Vec::new();let mut lineage=Vec::new();let intent=target(Phase::Close,false,"B");
        let plan=freeze_plan(None, &intent,"2024-07-03","2024-07-03",wallet.equity().unwrap(),&configs.keys().cloned().collect(),&scales,&rows,&sources,&matchers,&mut audit).unwrap();
        execute_plan(None,&request(),"2024-07-03",plan,intent.phase,false,false,&rows,&sources,&configs,&mut matchers,&wallet,&mut lineage,&mut audit).unwrap();
        assert_eq!(matchers["A"].snapshot().unwrap().reducer.position.quantity,0);assert_eq!(matchers["B"].snapshot().unwrap().reducer.position.quantity,40);
        assert_eq!(wallet.cash(),0);assert_eq!(wallet.equity().unwrap(),20_000);assert_eq!(lineage.len(),2);assert_eq!(lineage[1].target_timing.as_ref().unwrap()["target_weights"]["B"],1);
        assert!(lineage.iter().all(|row|row.target_timing.as_ref().unwrap()["reference_policy"]=="decision_completed_close"));
    }
    #[test]
    fn wave1_partial_adjustment_preserves_shared_cash_and_fully_fills() {
        let (scales, wallet, configs, mut matchers, rows, sources) = fixtures(2000, 2000, 500, 500);
        for symbol in ["A", "B"] {
            apply_v3_valuation_mark(matchers.get_mut(symbol).unwrap(), "pretrade", &rows[symbol][1],
                &mut Vec::new(), &mut Vec::new()).unwrap();
        }
        let fraction = crate::cash_execution_matcher::ExactWeight { numerator: 1, denominator: 4 };
        let mut audit = Vec::new();
        let mut lineage = Vec::new();
        let intent = target(Phase::Close, false, "B");
        let plan = freeze_plan(Some(&fraction), &intent, "2024-07-03", "2024-07-03", wallet.equity().unwrap(),
            &configs.keys().cloned().collect(), &scales, &rows, &sources, &matchers, &mut audit).unwrap();
        execute_plan(None,&request(), "2024-07-03", plan, intent.phase, false, false,
            &rows, &sources, &configs, &mut matchers, &wallet, &mut lineage, &mut audit).unwrap();
        // A held 10 lots worth 20,000. 7.5 target lots truncate to 7.
        // B buys 10 lots at 500. Residual cash = 3 * 2,000 - 10 * 500.
        assert_eq!(matchers["A"].snapshot().unwrap().reducer.position.quantity, 7);
        assert_eq!(matchers["B"].snapshot().unwrap().reducer.position.quantity, 10);
        assert_eq!((wallet.cash(), wallet.equity().unwrap()), (1000, 20_000));
        let orders = audit.iter().filter(|row| row.get("cancel_count").is_some()).collect::<Vec<_>>();
        assert_eq!(orders.len(), 2);
        assert!(orders.iter().all(|row| row["fill_count"] == 1 && row["cancel_count"] == 0));

        // +40% to -40% moves to +20%, a sale of two of the four existing lots.
        let crossed = crate::cash_execution_matcher::derive_adjusted_quantity(
            -8000, 1, 2000, &scales, 4, Some(&fraction)).unwrap();
        assert_eq!(crossed, 2);
    }

    #[test]
    fn flat_after_open_exit_and_zero_lot_still_gets_full_close_entry() {
        let (scales, wallet, configs, mut matchers, rows, sources) = fixtures(1000,1000,1000,1000);
        let symbols = configs.keys().cloned().collect();
        let mut audit = Vec::new();
        let mut lineage = Vec::new();
        let policy = crate::rebalance_policy::RebalancePolicy::from_contract(
            &json!({"initial_entry":"full","adjustment_fraction":0.25})).unwrap();
        let mut exit = target(Phase::Open, true, "A");
        exit.weights.insert("A".into(), json!(0));
        let plan = freeze_plan(None, &exit, "2024-07-03", "2024-07-02", 10_000,
            &symbols,&scales,&rows,&sources,&matchers,&mut audit).unwrap();
        execute_plan(None,&request(),"2024-07-03",plan,exit.phase,true,false,&rows,&sources,
            &configs,&mut matchers,&wallet,&mut lineage,&mut audit).unwrap();
        assert!(!lineage.is_empty());
        assert!(!has_position(&matchers).unwrap());
        for symbol in &symbols {
            apply_v3_valuation_mark(matchers.get_mut(symbol).unwrap(),"pretrade",&rows[symbol][1],
                &mut Vec::new(),&mut Vec::new()).unwrap();
        }
        let mut close = target(Phase::Close, false, "B");
        close.weights.insert("B".into(), json!(0.01));
        let mut plan = freeze_plan(policy.fraction(has_position(&matchers).unwrap()), &close,
            "2024-07-03","2024-07-03",10_000,&symbols,&scales,&rows,&sources,&matchers,&mut audit).unwrap();
        assert!(plan.iter().all(|row| row.1 == 0));
        close.weights.insert("B".into(), json!(1));
        plan = freeze_plan(policy.fraction(has_position(&matchers).unwrap()), &close,
            "2024-07-03","2024-07-03",10_000,&symbols,&scales,&rows,&sources,&matchers,&mut audit).unwrap();
        execute_plan(None,&request(),"2024-07-03",plan,close.phase,false,false,&rows,&sources,
            &configs,&mut matchers,&wallet,&mut lineage,&mut audit).unwrap();
        assert_eq!(matchers["B"].snapshot().unwrap().reducer.position.quantity,10);
        assert_eq!((wallet.cash(),wallet.equity().unwrap()),(0,10_000));
    }

    #[test]
    fn r1_calendar_open_then_close_reuses_one_wallet_and_phase_matcher() {
        let (scales,wallet,configs,mut matchers,rows,sources)=fixtures(1200,1500,2000,1800);
        let mut audit=Vec::new();let mut lineage=Vec::new();let intent=target(Phase::Open,true,"B");
        let plan=freeze_plan(None, &intent,"2024-07-03","2024-07-02",10_000,&configs.keys().cloned().collect(),&scales,&rows,&sources,&matchers,&mut audit).unwrap();
        assert_eq!(plan.iter().find(|row|row.0=="B").unwrap().1,10);
        execute_plan(None,&request(),"2024-07-03",plan,intent.phase,true,false,&rows,&sources,&configs,&mut matchers,&wallet,&mut lineage,&mut audit).unwrap();
        assert_eq!(matchers["B"].snapshot().unwrap().reducer.position.quantity,6);
        for symbol in ["A","B"] {apply_v3_valuation_mark(matchers.get_mut(symbol).unwrap(),"pretrade",&rows[symbol][1],&mut Vec::new(),&mut Vec::new()).unwrap();}
        assert_eq!(wallet.equity().unwrap(),10_800);
        let intent=target(Phase::Close,false,"A");
        let plan=freeze_plan(None, &intent,"2024-07-03","2024-07-03",10_800,&configs.keys().cloned().collect(),&scales,&rows,&sources,&matchers,&mut audit).unwrap();
        execute_plan(None,&request(),"2024-07-03",plan,intent.phase,false,false,&rows,&sources,&configs,&mut matchers,&wallet,&mut lineage,&mut audit).unwrap();
        assert_eq!(wallet.cash(),300);assert_eq!(matchers["A"].snapshot().unwrap().reducer.position.quantity,7);assert_eq!(matchers["B"].snapshot().unwrap().reducer.position.quantity,0);
        assert_eq!(wallet.equity().unwrap(),10_800);assert_eq!(lineage.len(),4);
        assert_eq!(lineage[0].target_timing.as_ref().unwrap()["fill_price_field"],"open");assert_eq!(lineage[3].target_timing.as_ref().unwrap()["fill_price_field"],"close");
    }
}
