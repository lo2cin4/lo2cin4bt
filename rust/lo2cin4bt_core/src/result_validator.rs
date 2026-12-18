mod bar_time_sources;
pub(crate) mod identity_index;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

use crate::bar_aggregation::{parse_utc_nanos, ExecutionBarIndex, SourceBar};

pub const RESULT_VALIDATION_SCHEMA_VERSION: &str = "result_validation_report.v1";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResultCheckStatus {
    Passed,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultValidationCheck {
    pub check_id: String,
    pub status: ResultCheckStatus,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultValidationReport {
    pub schema_version: String,
    pub status: String,
    pub result_schema_version: String,
    pub result_hash: String,
    pub table_row_counts: BTreeMap<String, usize>,
    pub checks: Vec<ResultValidationCheck>,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
}

type CashPortfolioProof<'a> = (
    &'a BTreeMap<String, crate::cash_quantity::ReducerConfig>,
    &'a BTreeMap<String, crate::cash_quantity::ReducerSnapshot>,
    &'a [crate::cash_financial_artifact_writer::CashValuationSeriesRow],
    &'a BTreeMap<String,Vec<SourceBar>>,
);

/// Validate actual cash events and NAV against the sealed raw source. This
/// replays financial state; cancellation/order reservation replay is not claimed.
#[expect(clippy::too_many_arguments, reason = "Keep the independent evidence and economic identity inputs explicit at the artifact boundary")]
pub(crate) fn validate_cash_account_projection<'a>(
    config: crate::cash_quantity::ReducerConfig, context: &crate::cash_quantity::cash_event_sink::CanonicalContext,
    cost: &crate::cash_execution_matcher::DeterministicExecutionCost, journal: impl Into<crate::cash_quantity::cash_event_sink::CashJournalSource<'a>>,
    sources: &BTreeMap<String, SourceBar>, rows: &[crate::cash_financial_artifact_writer::CashValuationSeriesRow],
    lineage: &[crate::cash_financial_artifact_writer::CashFillLineageRow], terminal: &crate::cash_quantity::ReducerSnapshot,
    source_hash: &str, request_hash: &str, financial_digest: &str, price_identity: &str,
    stock: &BTreeMap<String, crate::market_data_kernel::StockBasisRow>, next_open: bool, settlement_policy: Option<&Value>,
    portfolio: Option<CashPortfolioProof<'_>>,
    reinvestment_request: Option<&crate::engine_request::EngineRequestV2>,
    source_context: Option<(&crate::market_data_kernel::MarketDataBundleV3,&str)>,
    interest_schedule: Option<&BTreeMap<i64, crate::idle_cash_interest::Accrual>>,
) -> Result<ResultValidationReport, ResultValidationError> {
    use crate::cash_quantity::{CashQuantityReducer, ReducerEvent, EventEnvelope, Side, price_quantity_to_money};
    use crate::cash_quantity::cash_event_sink::verify_canonical_event_payload;
    let sink = journal.into().open().map_err(cash_validation_error)?;
    sink.validate_posting_ownership().map_err(cash_validation_error)?;
    let configs = portfolio.map(|(configs, _, _, _)| configs.clone()).unwrap_or_else(|| BTreeMap::from([(config.identity.instrument.clone(), config.clone())]));
    let mut stock_policies=BTreeMap::new();let mut financial_stock=BTreeMap::new();
    for (symbol,cfg) in &configs {
        let mut policy=reinvestment_request.and_then(|request|request.simulation.cash_quantity_capability.as_ref())
            .map(|capability|capability["stock_price_basis_policy"].clone()).unwrap_or(Value::Null);
        if let Some(override_policy)=reinvestment_request.and_then(|request|request.simulation.cash_quantity_capability.as_ref())
            .and_then(|capability|capability["instrument_policies"][symbol].get("stock_price_basis_policy")) {policy=override_policy.clone();}
        let original=stock.iter().filter(|(_,row)|row.symbol==*symbol).map(|(id,row)|(id.clone(),row.clone())).collect::<BTreeMap<_,_>>();
        financial_stock.extend(crate::market_data_kernel::stock_share_units::financial_rows(&original,&policy,&cfg.scales).map_err(cash_validation_error)?);
        stock_policies.insert(symbol.clone(),policy);
    }
    let restored_symbols=stock_policies.iter().filter(|(_,policy)|crate::market_data_kernel::stock_share_units::restores(policy)).map(|(symbol,_)|symbol.clone()).collect();
    let stock_factors=crate::market_data_kernel::stock_share_units::FactorIndex::new_for_symbols(stock,&restored_symbols).map_err(cash_validation_error)?;
    let wallet = crate::cash_wallet::CashWallet::new(config.initial_cash, config.identity.base_currency.clone(), &config.scales).map_err(cash_validation_error)?;
    let margin=reinvestment_request.and_then(|r|r.simulation.cash_quantity_capability.as_ref()).filter(|c|c["schema_version"]=="cash_quantity_execution.v5");
    if let Some(cap)=margin {wallet.enable_stock_margin(crate::stock_margin::StockMarginPolicy::parse(&cap["stock_margin_policy"]).map_err(cash_validation_error)?).map_err(cash_validation_error)?;}
    let mut replays = BTreeMap::new();
    for (symbol, cfg) in &configs {
        let mut reducer = CashQuantityReducer::new(cfg.clone()).map_err(cash_validation_error)?;
        reducer.attach_shared_account(wallet.clone(), None).map_err(cash_validation_error)?;
        replays.insert(symbol.clone(), reducer);
    }
    let reference_directions=if margin.is_some() && reinvestment_request.is_some_and(|r|!r.strategy.decision_plan.signals["position_decision"].is_null()) {
        let (manifest,root)=source_context.ok_or_else(||ResultValidationError("stock reference raw context missing".into()))?;
        crate::stock_margin_source::same_session_directions(reinvestment_request.unwrap(),manifest,std::path::Path::new(root)).map_err(cash_validation_error)?
    }else{BTreeMap::new()};
    let mut stock_reservations:BTreeMap<String,StockReplayReservation>=BTreeMap::new();
    let events=reinvestment_request.and_then(|r|r.simulation.execution.as_ref());
    let impact_model=reinvestment_request.and_then(|r|r.simulation.cost_model.as_ref());
    let splits=crate::execution_policy::split_history(stock);
    let mut tranche_volume=BTreeMap::new();
    let mut tranches=if let Some(exec)=events {
        let (_,_,marks,bars)=portfolio.ok_or_else(||ResultValidationError("tranche evidence missing".into()))?;
        let sessions=marks.iter().map(|row|sources.get(&row.source_row_id).map(|s|s.session_label.clone())
            .ok_or_else(||ResultValidationError("tranche mark source missing".into()))).collect::<Result<Vec<_>,_>>()?;
        Some(crate::execution_policy::tranches::Book::new(Some(exec),&sessions,bars,&config.scales).map_err(cash_validation_error)?)
    } else {None};
    let mut last_completed_nav=config.initial_cash;
    let adjustment = reinvestment_request
        .map(|request| crate::rebalance_policy::RebalancePolicy::from_contract(&request.strategy.decision_plan.rebalance))
        .transpose().map_err(cash_validation_error)?.unwrap_or_default();
    let mut replay_holdings = BTreeMap::new();
    let mut held_phase = None;
    let mut phase_opening_holdings = BTreeMap::new();
    let mut stock_frozen_nav:BTreeMap<i64,i64>=BTreeMap::new();
    let mut last_global_sequence = None;
    let mut stock_close_seen=std::collections::BTreeSet::new();
    let mut stock_mark_sessions=BTreeMap::new();
    let mut interest_due = interest_schedule.cloned().unwrap_or_default();
    let mut stock_borrow_due=std::collections::BTreeSet::new();
    let mut last_global_time = None;
    let global_marks = portfolio.map(|(_, _, rows, _)| rows.iter().map(|row| (row.stable_mark_event_id.as_str(), row)).collect::<BTreeMap<_,_>>()).unwrap_or_default();
    let mut global_mark_count = 0;
    let marks = rows.iter().map(|row| (row.stable_mark_event_id.as_str(), row)).collect::<BTreeMap<_, _>>();
    let fills = lineage.iter().map(|row| (row.fill_id.as_str(), row)).collect::<BTreeMap<_, _>>();
    if marks.len() != rows.len() || fills.len() != lineage.len() { return Err(ResultValidationError("duplicate cash projection identities".into())); }
    let reinvestment_enabled=reinvestment_request.map(|request|crate::cash_quantity_contract::reinvestment_enabled(request.simulation.account.dividend_reinvestment_policy.as_ref())).transpose().map_err(cash_validation_error)?.unwrap_or(false);
    let mut settled_parents:BTreeMap<String,(String,i64,i64)>=BTreeMap::new();
    let mut reinvested_parents=BTreeSet::new();
    let mut order_budgets:BTreeMap<String,(i64,i64)>=BTreeMap::new();
    let mut accepted_target_clock:BTreeMap<String,(String,i64)>=BTreeMap::new();
    let mut order_metadata:BTreeMap<String,crate::cash_quantity::cash_event_sink::CashOrderMetadata>=BTreeMap::new();
    let mut pending_sells:BTreeMap<String,(String,i64)>=BTreeMap::new();
    let mut desired_active:BTreeMap<String,bool>=BTreeMap::new();
    // Native fill lineage binds a target order's completed sizing reference.
    // Reading lineage for validation does not make its future execution quote available.
    let mut target_order_references:BTreeMap<String,(String,Value)>=BTreeMap::new();
    if margin.is_some() {
        let mut reference_cursor=0;
        loop {
            let page=sink.stream_full(reference_cursor,1024).map_err(cash_validation_error)?;
            if page.is_empty() {break;}
            for stored in &page {
                let event=verify_canonical_event_payload(&stored.canonical_payload,context).map_err(cash_validation_error)?.event;
                if event.event_kind=="fill" {
                    if let Some(target)=event.fill_id.as_ref().and_then(|id|fills.get(id.as_str())).and_then(|link|link.target_timing.as_ref()) {
                        let order=event.order_id.ok_or_else(||ResultValidationError("stock target order identity missing".into()))?;
                        let symbol=event.instrument.ok_or_else(||ResultValidationError("stock target instrument missing".into()))?;
                        let reference=(symbol,target.clone());
                        if target_order_references.get(&order).is_some_and(|old|old!=&reference) {return Err(ResultValidationError("stock order target reference changed".into()));}
                        target_order_references.insert(order,reference);
                    }
                }
            }
            reference_cursor=page.last().unwrap().cursor;
        }
    }
    let mut cursor = 0;
    let mut mark_count = 0;
    let mut fill_count = 0;
    loop {
        let page = sink.stream_full(cursor, 1024).map_err(cash_validation_error)?;
        if page.is_empty() { break; }
        let projections: BTreeMap<_,_>=sink.stream_display_projection(cursor,1024).map_err(cash_validation_error)?.into_iter().map(|(_,id,value)|(id,value)).collect();
        for stored in &page {
            let event = verify_canonical_event_payload(&stored.canonical_payload, context).map_err(cash_validation_error)?.event;
            let config = configs.get(event.instrument.as_deref().unwrap_or(&config.identity.instrument)).ok_or_else(|| ResultValidationError("cash event unknown instrument".into()))?;
            let replay = replays.get_mut(event.instrument.as_deref().unwrap_or(&config.identity.instrument)).ok_or_else(|| ResultValidationError("cash replay instrument missing".into()))?;
            let global_sequence = event.sequence_decimal.parse::<u64>().map_err(cash_validation_error)?;
            if last_global_sequence.is_some_and(|previous| global_sequence <= previous) { return Err(ResultValidationError("cash global sequence differs".into())); }
            last_global_sequence = Some(global_sequence);
            let global_time=event.effective_time_decimal.parse::<i64>().map_err(cash_validation_error)?;
            if last_global_time.is_some_and(|previous|global_time<previous) {return Err(ResultValidationError("cash global source time reversed".into()));}
            last_global_time=Some(global_time);
            let number = |text: &str| text.parse::<i64>().map_err(|e| ResultValidationError(e.to_string()));
            let envelope = EventEnvelope { event_id: event.event_id.clone(), effective_time: number(&event.effective_time_decimal)?,
                sequence: event.sequence_decimal.parse().map_err(|e: std::num::ParseIntError| ResultValidationError(e.to_string()))?, identity: config.identity.clone() };
            let order_id = || event.order_id.clone().ok_or_else(|| ResultValidationError("cash order identity missing".into()));
            let mut expected_split_resolution=None;
            let mut new_stock_reserve=None;
            let action = match event.event_kind.as_str() {
                "accepted_order" => {
                    let id=order_id()?;
                    let side=match event.side.as_str(){"Buy"=>Side::Buy,"Sell"=>Side::Sell,_=>return Err(ResultValidationError("invalid cash side".into()))};
                    if let Some(budget)=event.cash_budget_limit_atoms {
                        if side!=Side::Buy || budget<0 || budget%config.scales.money_increment!=0 || order_budgets.insert(id.clone(),(budget,0)).is_some() {return Err(ResultValidationError("cash order budget invalid or duplicate".into()));}
                    }
                    if let Some(metadata)=&event.order_metadata {
                        let parent=settled_parents.get(&metadata.parent_settlement_id).ok_or_else(||ResultValidationError("reinvestment parent not settled".into()))?;
                        let reference=sources.get(&metadata.reference_source_row_id).ok_or_else(||ResultValidationError("reinvestment reference missing".into()))?;
                        let fixed_positive=reinvestment_request.and_then(|request|request.strategy.decision_plan.allocation["weights"].get(&config.identity.instrument)).and_then(Value::as_f64).map(|weight|weight>0.0);
                        let positive=fixed_positive.unwrap_or(*desired_active.get(&config.identity.instrument).unwrap_or(&false));
                        if !reinvestment_enabled || metadata.order_source!="simulated_dividend_reinvestment" || metadata.symbol!=config.identity.instrument || parent.0!=config.identity.instrument
                            || metadata.net_credit_atoms!=parent.1 || event.cash_budget_limit_atoms!=Some(metadata.cash_budget_limit_atoms) || metadata.cash_budget_limit_atoms>parent.1
                            || metadata.submitted_at!=envelope.effective_time || metadata.reference_available_at!=parse_utc_nanos(&reference.available_timestamp).map_err(cash_validation_error)?
                            || metadata.reference_available_at>metadata.submitted_at || metadata.submitted_at>=metadata.activation_at || parent.2>metadata.submitted_at
                            || metadata.held_quantity_atoms!=replay.position().quantity || metadata.held_quantity_atoms<=0 || !positive || !metadata.desired_target_positive || metadata.pending_sell
                            || pending_sells.values().any(|(symbol,quantity)|symbol==&config.identity.instrument && *quantity>0)
                            || !reinvested_parents.insert(metadata.parent_settlement_id.clone()) {
                            return Err(ResultValidationError("reinvestment parent/mode/time/eligibility differs".into()));
                        }
                        order_metadata.insert(id.clone(),metadata.clone());
                    } else {
                        desired_active.insert(config.identity.instrument.clone(),side==Side::Buy);
                    }
                    if margin.is_some() {
                        let reference_price=if let Some((symbol,target))=target_order_references.get(&id) {
                            if symbol!=&config.identity.instrument {return Err(ResultValidationError("stock reservation reference symbol differs".into()));}
                            let reference_id=target["reference_source_row_id"].as_str().ok_or_else(||ResultValidationError("stock reservation reference missing".into()))?;
                            let reference=sources.get(reference_id).ok_or_else(||ResultValidationError("stock reservation raw reference missing".into()))?;
                            validate_stock_reference_clock(target,parse_utc_nanos(&reference.available_timestamp).map_err(cash_validation_error)?,envelope.effective_time)?;
                            Some(stock_frozen_reference_price(reference_id,reference,symbol,stock,&stock_policies[symbol],&stock_factors,&config.scales)?)
                        } else {None};
                        new_stock_reserve=Some(stock_replay_reservation(replay,cost,side,number(&event.quantity_decimal)?,reference_price)?);
                    }
                    if side==Side::Sell {pending_sells.insert(id.clone(),(config.identity.instrument.clone(),number(&event.quantity_decimal)?));}
                    if portfolio.is_some() {accepted_target_clock.insert(id.clone(),(config.identity.instrument.clone(),envelope.effective_time));}
                    ReducerEvent::AcceptedOrder {envelope,order_id:id,side,requested_quantity:number(&event.quantity_decimal)?,cash_budget_limit_atoms:event.cash_budget_limit_atoms,order_metadata:event.order_metadata.clone()}
                },
                "fill" => {
                    let fill_id = event.fill_id.clone().ok_or_else(|| ResultValidationError("cash fill ID missing".into()))?;
                    let link = fills.get(fill_id.as_str()).ok_or_else(|| ResultValidationError("cash fill lineage missing".into()))?;
                    let prior = sources.get(&link.prior_capacity_source_row_id).ok_or_else(|| ResultValidationError("cash prior capacity raw source missing".into()))?;
                    let source = sources.get(&link.execution_source_row_id).ok_or_else(|| ResultValidationError("cash fill raw source missing".into()))?;
                    if !stock.is_empty() && (stock.get(&link.execution_source_row_id).is_none_or(|row|row.symbol != config.identity.instrument) || stock.get(&link.prior_capacity_source_row_id).is_none_or(|row|row.symbol != config.identity.instrument)) {return Err(ResultValidationError("cash fill instrument/source differs".into()));}
                    let side = match event.side.as_str(){"Buy"=>Side::Buy,"Sell"=>Side::Sell,_=>return Err(ResultValidationError("invalid cash side".into()))};
                    let drip=order_metadata.get(&order_id()?);
                    if event.order_metadata.as_ref()!=drip {return Err(ResultValidationError("cash order provenance changed".into()));}
                    let target = link.target_timing.as_ref();
                    let open_fill = if let Some(target) = target {
                        if portfolio.is_none() || drip.is_some() { return Err(ResultValidationError("target timing requires strategy portfolio fill".into())); }
                        let field = target["fill_price_field"].as_str().ok_or_else(||ResultValidationError("target fill price field missing".into()))?;
                        if !matches!(field,"open"|"close") { return Err(ResultValidationError("target fill price field invalid".into())); }
                        let activation = target["activation_at"].as_str().ok_or_else(||ResultValidationError("target activation missing".into()))?.parse::<i64>().map_err(cash_validation_error)?;
                        let prepared = target["prepared_at"].as_str().ok_or_else(||ResultValidationError("target prepared time missing".into()))?.parse::<i64>().map_err(cash_validation_error)?;
                        let admitted = target["admitted_at"].as_str().ok_or_else(||ResultValidationError("target admission missing".into()))?.parse::<i64>().map_err(cash_validation_error)?;
                        if accepted_target_clock.get(&order_id()?)!=Some(&(config.identity.instrument.clone(),admitted)) {
                            return Err(ResultValidationError("target claimed admission differs from accepted native order".into()));
                        }
                        let reference = sources.get(target["reference_source_row_id"].as_str().ok_or_else(||ResultValidationError("target reference missing".into()))?).ok_or_else(||ResultValidationError("target reference raw source missing".into()))?;
                        let available = parse_utc_nanos(&reference.available_timestamp).map_err(cash_validation_error)?;
                        let claimed_available = target["reference_available_at"].as_str().ok_or_else(||ResultValidationError("target reference clock missing".into()))?.parse::<i64>().map_err(cash_validation_error)?;
                        if claimed_available != available || available > prepared || prepared > admitted || admitted > activation || activation != envelope.effective_time {
                            return Err(ResultValidationError("target reference/admission/fill clocks differ".into()));
                        }
                        match target["reference_policy"].as_str() {
                            Some("previous_completed_close") if reference.session_label < source.session_label => {},
                            Some("decision_completed_close") if field == "close" && reference.session_label == source.session_label && prepared == activation => {},
                            _ => return Err(ResultValidationError("target reference policy/source differs".into())),
                        }
                        if events.is_some() {
                            if target["reason"]!="event_tranches" || (field=="open")!=(target["reference_policy"]=="previous_completed_close") {
                                return Err(ResultValidationError("tranche order timing differs".into()));
                            }
                        } else if margin.is_some() {
                            let selection=&target["selection"];
                            if target["reason"]=="stock_maintenance_reduce_only" {
                                if field!="close" || target["target_weights"][&config.identity.instrument]!=serde_json::json!(0) || selection["maintenance_trigger"]["maintenance_breached"]!=true {return Err(ResultValidationError("stock maintenance target must be reduce-only published close".into()));}
                            } else if let Some(expected)=reference_directions.get(&source.session_label) {
                                crate::stock_margin_source::verify_target(expected,selection,&target["target_weights"][&config.identity.instrument],field=="open").map_err(cash_validation_error)?;
                            } else if !reference_directions.is_empty() {return Err(ResultValidationError("stock target has no eligible reference direction".into()));}
                            let claimed_nav=selection["planning_nav_atoms"].as_str().ok_or_else(||ResultValidationError("stock frozen NAV missing".into()))?.parse::<i64>().map_err(cash_validation_error)?;
                            let observed_nav=if field=="open" {last_completed_nav}else{wallet.equity().map_err(cash_validation_error)?};
                            let expected_nav=*stock_frozen_nav.entry(prepared).or_insert(observed_nav);
                            if claimed_nav!=expected_nav {return Err(ResultValidationError("stock frozen reference NAV differs".into()));}
                            let ratio=crate::engine_runtime::position_decision::exact_allocation_weight(&target["target_weights"][&config.identity.instrument]).map_err(cash_validation_error)?;
                            let reference_id=target["reference_source_row_id"].as_str().ok_or_else(||ResultValidationError("stock frozen reference missing".into()))?;
                            let ref_price=stock_frozen_reference_price(reference_id,reference,&config.identity.instrument,stock,
                                &stock_policies[&config.identity.instrument],&stock_factors,&config.scales)?;
                            let held = replay.position().quantity;
                            let phase = (source.session_label.as_str(), field);
                            if held_phase != Some(phase) {
                                phase_opening_holdings.clone_from(&replay_holdings);
                                held_phase = Some(phase);
                            }
                            let starting_held = phase_opening_holdings.get(&config.identity.instrument).copied().unwrap_or(0);
                            let entered = phase_opening_holdings.values().any(|quantity| *quantity != 0);
                            let fraction = if target["reason"] == "stock_maintenance_reduce_only" {
                                None
                            } else {
                                adjustment.fraction(entered)
                            };
                            let target_q = crate::cash_execution_matcher::derive_adjusted_quantity(
                                i128::from(claimed_nav) * i128::from(ratio.numerator), i128::from(ratio.denominator),
                                ref_price, &config.scales, starting_held, fraction,
                            ).map_err(cash_validation_error)?;
                            let category=target["stock_segment"].as_u64().ok_or_else(||ResultValidationError("stock order segment missing".into()))?;
                            let delta=target_q.checked_sub(held).and_then(i64::checked_abs).ok_or_else(||ResultValidationError("stock target delta overflow".into()))?;
                            let requested=if category<=1 {held.checked_abs().map(|q|q.min(delta))}else{Some(delta)}.ok_or_else(||ResultValidationError("stock requested quantity overflow".into()))?;
                            let order=replay.order(&order_id()?).ok_or_else(||ResultValidationError("stock accepted order missing".into()))?;
                            if order.requested!=requested {return Err(ResultValidationError("stock frozen target/order quantity differs".into()));}
                        }
                        field == "open"
                    } else { drip.is_some() || if portfolio.is_some() { false } else { next_open || side == Side::Buy } };
                    if let Some(metadata)=drip {if metadata.activation_at!=envelope.effective_time {return Err(ResultValidationError("reinvestment activation time differs".into()));}}
                    let raw = if open_fill { source.open } else { source.close };
                    let expected_time = if open_fill { &source.bar_open_timestamp } else { &source.event_timestamp };
                    if parse_utc_nanos(expected_time).map_err(cash_validation_error)? != envelope.effective_time
                        || link.destination_row_id != link.execution_source_row_id { return Err(ResultValidationError("cash fill source time/identity differs".into())); }
                    let stock_policy=&stock_policies[&config.identity.instrument];
                    let restoring=crate::market_data_kernel::stock_share_units::restores(stock_policy);
                    let raw_atoms = if restoring {
                        let original=stock.get(&link.execution_source_row_id).ok_or_else(||ResultValidationError("restored fill original source missing".into()))?;
                        let factor=stock_factors.factor(&original.symbol,&original.session_label,&original.basis_asof).map_err(cash_validation_error)?;
                        let atoms=crate::market_data_kernel::stock_share_units::price_atoms(if open_fill {original.quote_open} else {original.quote_close},factor,i64::from(config.scales.price_scale),config.scales.price_increment).map_err(cash_validation_error)?;
                        if raw.to_bits()!=(atoms as f64/10_f64.powi(config.scales.price_scale as i32)).to_bits() {return Err(ResultValidationError("restored fill source projection differs".into()));}
                        atoms
                    } else {validated_cash_source_atoms(raw,&config.scales,!stock.is_empty())?};
                    let price = number(&event.price_decimal)?;
                    let quantity = number(&event.quantity_decimal)?;
                    let capacity = if restoring {
                        let original=stock.get(&link.execution_source_row_id).ok_or_else(||ResultValidationError("restored capacity destination missing".into()))?;
                        let previous=stock.get(&link.prior_capacity_source_row_id).ok_or_else(||ResultValidationError("restored capacity original source missing".into()))?;
                        let factor=stock_factors.factor(&original.symbol,&original.session_label,&original.basis_asof).map_err(cash_validation_error)?;
                        crate::market_data_kernel::stock_share_units::capacity_atoms(previous.quote_volume,factor,i64::from(config.scales.quantity_scale),config.scales.quantity_increment).map_err(cash_validation_error)? as i128
                    } else {crate::binance_market_data_ingress::derived_cash_capacity_atoms(prior.volume, config.scales.quantity_scale as usize, config.scales.quantity_increment as i128).map_err(cash_validation_error)?.parse::<i128>().map_err(cash_validation_error)?};
                    if quantity as i128 > capacity
                        || parse_utc_nanos(&prior.available_timestamp).map_err(cash_validation_error)? > envelope.effective_time {
                        return Err(ResultValidationError("cash fill exceeds prior completed source volume".into()));
                    }
                    let fee = number(&event.fee_decimal)?;
                    let expected_price=if let Some(model)=impact_model {
                        let bars=portfolio.and_then(|p|p.3.get(&config.identity.instrument)).ok_or_else(||ResultValidationError("liquidity history missing".into()))?;
                        let order=replay.order(&order_id()?).ok_or_else(||ResultValidationError("liquidity order missing".into()))?;
                        let quote=model.liquidity_impact.quote(bars,splits.get(&config.identity.instrument),&source.session_label,order.requested,raw_atoms,&config.scales).map_err(cash_validation_error)?;
                        if target.and_then(|t|t.get("liquidity_impact"))!=Some(&serde_json::json!(quote)) {
                            return Err(ResultValidationError("liquidity evidence differs from sealed history".into()));
                        }
                        crate::cash_execution_matcher::effective_price_nano_bps(raw_atoms,side,quote.nano_bps(),config.scales.price_increment)
                    }else{
                        crate::cash_execution_matcher::effective_price(raw_atoms,side,cost.slippage.bps,config.scales.price_increment)
                    }.map_err(cash_validation_error)?;
                    if let Some(book)=&mut tranches {
                        let total=tranche_volume.entry((config.identity.instrument.clone(),envelope.effective_time)).or_insert(0i128);
                        *total+=i128::from(quantity);
                        if *total>capacity {return Err(ResultValidationError("tranche executions exceed prior capacity".into()));}
                        let selection=target.and_then(|t|t.get("selection")).ok_or_else(||ResultValidationError("missing tranche source".into()))?;
                        let gross=price_quantity_to_money(price,quantity,&config.scales).map_err(cash_validation_error)?;
                        book.fill(&source.session_label,open_fill,&config.identity.instrument,selection,
                            crate::execution_policy::tranches::Fill {
                                delta: if side == Side::Buy { quantity } else { -quantity },
                                gross,
                                fee,
                            }).map_err(cash_validation_error)?;
                    }
                    if price != expected_price
                        || fee != crate::cash_execution_matcher::fill_fee(price, quantity, &config.scales, &cost.fee).map_err(cash_validation_error)? {
                        return Err(ResultValidationError("cash fill price/cost differs from raw source and request".into()));
                    }
                    if margin.is_some() {
                        let reservation=stock_reservations.get(&order_id()?).ok_or_else(||ResultValidationError("stock fill reservation missing".into()))?;
                        let other_cash=wallet.reserved().map_err(cash_validation_error)?.checked_sub(reservation.cash).ok_or_else(||ResultValidationError("stock other cash reserve overflow".into()))?;
                        let other_margin=wallet.risk_reserved().map_err(cash_validation_error)?.checked_sub(reservation.margin).ok_or_else(||ResultValidationError("stock other margin reserve overflow".into()))?;
                        if !crate::stock_margin::StockPlanning::new(replay).map_err(cash_validation_error)?.permits(side,quantity,price,fee,other_cash,other_margin,&config.scales,raw_atoms).map_err(cash_validation_error)? {return Err(ResultValidationError("stock physical cash/restricted proceeds/initial margin rejected fill".into()));}
                    }
                    if let Some((budget,spent))=order_budgets.get_mut(&order_id()?) {
                        let gross=price_quantity_to_money(price,quantity,&config.scales).map_err(cash_validation_error)?;
                        *spent=spent.checked_add(gross).and_then(|debit|debit.checked_add(fee)).ok_or_else(||ResultValidationError("cash order budget overflow".into()))?;
                        if *spent>*budget || event.cash_budget_limit_atoms!=Some(*budget) {return Err(ResultValidationError("cash order exceeds lifetime gross plus fee budget".into()));}
                    }
                    if let Some((_,remaining))=pending_sells.get_mut(&order_id()?) {*remaining=remaining.checked_sub(quantity).ok_or_else(||ResultValidationError("pending sell quantity overflow".into()))?;}
                    fill_count += 1;
                    ReducerEvent::Fill { envelope, fill_id, order_id: order_id()?, quantity, price, fee }
                },
                "corporate_action" => {

                    let action=event.corporate_action.clone().ok_or_else(||ResultValidationError("stock action payload missing".into()))?;
                    if action.corporate_action_knowledge.as_deref()!=Some("assumed_at_effective_open") || action.settlement_policy.as_ref()!=settlement_policy {return Err(ResultValidationError("corporate action knowledge/settlement policy differs".into()));}
                    let source=financial_stock.get(&action.source_row_id).ok_or_else(||ResultValidationError("stock action source missing".into()))?;
                    if source.symbol != config.identity.instrument { return Err(ResultValidationError("stock action instrument differs".into())); }
                    if action.kind!="split" && (!source.dividends.is_some_and(|v|v>0.0) || settlement_policy.is_none()) { return Err(ResultValidationError("stock dividend source/policy missing".into())); }
                    match action.kind.as_str() {
                        "split" => {
                            if (source.source_basis!="raw_tradable" && !crate::market_data_kernel::stock_share_units::restores(&stock_policies[&config.identity.instrument])) || source.dividends.is_some_and(|v|v>0.0) {return Err(ResultValidationError("split basis/order unresolved".into()));}
                            if action.split_numerator<=0 || action.split_denominator<=0 {return Err(ResultValidationError("split ratio invalid".into()));}
                            let capability=reinvestment_request.and_then(|request|request.simulation.cash_quantity_capability.as_ref());
                            let resolution_required=capability.is_some_and(|capability|capability["corporate_actions"]["schema_version"]=="corporate_action_policy.v3");
                            if resolution_required!=action.simulation_resolution.is_some() {return Err(ResultValidationError("split simulated resolution policy differs".into()));}
                            if let Some(resolution)=&action.simulation_resolution {
                                let original=stock.get(&action.source_row_id).ok_or_else(||ResultValidationError("split resolution original missing".into()))?;
                                let factor=stock_factors.factor(&original.symbol,&original.session_label,&original.basis_asof).map_err(cash_validation_error)?;
                                let open=crate::market_data_kernel::stock_share_units::price_atoms(original.quote_open,factor,i64::from(config.scales.price_scale),config.scales.price_increment).map_err(cash_validation_error)?;
                                if resolution.policy!="simulated_cash_in_lieu_at_effective_open" || resolution.price_atoms!=open
                                    || resolution.price_scale!=config.scales.price_scale || resolution.source_row_id!=action.source_row_id {
                                    return Err(ResultValidationError("split simulated resolution raw open differs".into()));
                                }
                                let before=replay.snapshot();let q=before.position.quantity as i128;
                                if q<0 {return Err(ResultValidationError("split resolution is long-only".into()));}
                                let total=q.checked_mul(action.split_numerator as i128).ok_or_else(||ResultValidationError("split verification overflow".into()))?;
                                let denominator=action.split_denominator as i128;
                                let retained=total/denominator/config.scales.quantity_increment as i128*config.scales.quantity_increment as i128;
                                let remainder=total-retained*denominator;
                                let scale=config.scales.money_scale.checked_sub(config.scales.price_scale+config.scales.quantity_scale).ok_or_else(||ResultValidationError("split resolution scale invalid".into()))?;
                                let amount=(open as i128).checked_mul(remainder).and_then(|v|v.checked_mul(10i128.checked_pow(scale)?)).ok_or_else(||ResultValidationError("split verification cash overflow".into()))?;
                                let divisor=denominator*config.scales.money_increment as i128;
                                let credit=(amount/divisor+i128::from((amount%divisor)*2>=divisor))*config.scales.money_increment as i128;
                                let basis=if total==0 {0} else {(before.position.gross_basis as i128)*remainder/total};
                                let fee=if total==0 {0} else {(before.position.entry_fee_pool as i128)*remainder/total};
                                expected_split_resolution=Some((retained,credit,basis,fee,before.position.gross_basis as i128,before.position.entry_fee_pool as i128,before.position.realized as i128));
                            }
                            let ratio=crate::engine_runtime::cash_corporate_actions::split_ratio(source.stock_splits.ok_or_else(||ResultValidationError("split source missing".into()))?).map_err(cash_validation_error)?;
                            let bar=sources.get(&action.source_row_id).ok_or_else(||ResultValidationError("split clock missing".into()))?;
                            if ratio!=(action.split_numerator,action.split_denominator) || action.source_action_id!=format!("{}::split",source.source_row_id) || parse_utc_nanos(&bar.bar_open_timestamp).map_err(cash_validation_error)?!=envelope.effective_time {return Err(ResultValidationError("split ratio/time/source differs".into()));}
                        },
                        "dividend_receivable" => {
                            let bar=sources.get(&action.source_row_id).ok_or_else(||ResultValidationError("stock action clock missing".into()))?;
                            let expected=crate::perpetual_account_data::decimal_to_atoms(&source.dividends.ok_or_else(||ResultValidationError("dividend coverage missing".into()))?.to_string(),config.scales.money_scale,true).map_err(cash_validation_error)?;
                            if action.eligible_quantity_atoms!=replay.snapshot().position.quantity.to_string() || action.source_action_id!=format!("{}::dividend_exdate",source.source_row_id) || action.per_share_money_atoms.as_deref()!=Some(expected.to_string().as_str()) || action.per_share_money_scale!=config.scales.money_scale || parse_utc_nanos(&bar.bar_open_timestamp).map_err(cash_validation_error)?!=envelope.effective_time || action.simulated_settlement.is_some() {
                                return Err(ResultValidationError("stock dividend/source/policy differs".into()));
                            }
                        },
                        "dividend_simulated_settlement" => {
                            let policy=settlement_policy.ok_or_else(||ResultValidationError("settlement policy missing".into()))?;
                            let days=crate::cash_quantity_contract::validate_dividend_settlement_policy(policy).map_err(cash_validation_error)?;
                            let sessions=sources.iter().filter(|(row_id,_)|financial_stock.get(*row_id).is_some_and(|row|row.symbol==config.identity.instrument)).map(|(_,bar)|bar.session_label.clone()).collect::<BTreeSet<_>>();
                            let (due,label)=crate::market_data_kernel::first_dividend_settlement_session(&source.session_label,days,&sessions).map_err(cash_validation_error)?.ok_or_else(||ResultValidationError("settlement has no later execution session".into()))?;
                            let bar=sources.iter().find(|(row_id,bar)|bar.session_label==label && financial_stock.get(*row_id).is_some_and(|row|row.symbol==config.identity.instrument)).map(|(_,bar)|bar).ok_or_else(||ResultValidationError("settlement session missing".into()))?;
                            let meta=action.simulated_settlement.as_ref().ok_or_else(||ResultValidationError("settlement metadata missing".into()))?;
                            let parent=format!("{}::dividend_exdate",source.source_row_id);
                            if action.source_action_id!=format!("{}::dividend_simulated_settlement",source.source_row_id) || action.parent_action_id.as_deref()!=Some(parent.as_str()) || meta.schema_version!="simulated_dividend_settlement.v1" || meta.delay_calendar_days!=days || meta.due_calendar_date!=due || meta.effective_session_label!=label || meta.settlement_source!="simulation_policy_not_provider_payment" || meta.effective_time_ns!=envelope.effective_time || parse_utc_nanos(&bar.bar_open_timestamp).map_err(cash_validation_error)?!=envelope.effective_time || action.settlement_money_atoms.is_none() {
                                return Err(ResultValidationError("simulated settlement source/policy/time differs".into()));
                            }
                        },
                        _=>return Err(ResultValidationError("unsupported stock action".into())),
                    }
                    ReducerEvent::CorporateAction{envelope,action}
                },
                "cash_interest_accrual" => {
                    let mut expected = interest_due.remove(&envelope.effective_time)
                        .ok_or_else(|| ResultValidationError("unexpected interest posting".into()))?;
                    expected.principal_atoms = wallet.interest_principal().map_err(cash_validation_error)?;
                    expected.interest_atoms = expected.amount(config.scales.money_increment).map_err(cash_validation_error)?;
                    if event.idle_cash_interest.as_ref() != Some(&expected)
                        || event.event_id != format!("{}::cash-interest::{}", config.identity.account_id, expected.period_end)
                        || configs.keys().next() != Some(&config.identity.instrument) {
                        return Err(ResultValidationError("cash interest source, amount or identity differs".into()));
                    }
                    ReducerEvent::CashInterestAccrual { envelope, accrual: expected }
                }
                "stock_borrow_fee" => {
                    let policy=wallet.stock_policy().map_err(cash_validation_error)?.ok_or_else(||ResultValidationError("borrow requires stock margin".into()))?;
                    let source=event.stock_borrow.clone().ok_or_else(||ResultValidationError("borrow source missing".into()))?;
                    let raw=sources.get(&source.source_row_id).ok_or_else(||ResultValidationError("borrow sealed source missing".into()))?;
                    let key=(config.identity.instrument.clone(),source.session_label.clone());
                    let price=replay.position_mark().ok_or_else(||ResultValidationError("borrow published close missing".into()))?;
                    if policy.borrow_bps==0 || source.schema_version!="stock_borrow_source.v1" || financial_stock.get(&source.source_row_id).is_none_or(|s|s.symbol!=config.identity.instrument) || raw.session_label!=source.session_label || parse_utc_nanos(&raw.event_timestamp).map_err(cash_validation_error)?!=envelope.effective_time || parse_utc_nanos(&raw.available_timestamp).map_err(cash_validation_error)?>envelope.effective_time
                        || event.event_id!=format!("{}::stock-borrow::{}::{}",config.identity.account_id,config.identity.instrument,source.session_label) || !stock_borrow_due.remove(&key) || !event.side.is_empty() || event.fill_id.is_some() || event.order_id.is_some() || number(&event.price_decimal)?!=price
                        || configs.keys().any(|s|stock_mark_sessions.get(s)!=Some(&source.session_label)) {return Err(ResultValidationError("borrow source/session/published marks/identity differs".into()));}
                    let q=number(&event.quantity_decimal)?;let notional=price_quantity_to_money(price,q,&config.scales).map_err(cash_validation_error)?;
                    let fee=policy.borrow_fee(notional,config.scales.money_increment).map_err(cash_validation_error)?;
                    if q!=replay.position().quantity.checked_abs().ok_or_else(||ResultValidationError("borrow quantity overflow".into()))? || number(&event.fee_decimal)?!=fee {return Err(ResultValidationError("borrow quantity/cost differs".into()));}
                    ReducerEvent::StockBorrowFee{envelope,source,quantity:q,price,fee}
                },
                "mark" => ReducerEvent::Mark { envelope, price: Some(number(&event.price_decimal)?) },
                "cancel_requested" | "cancel_acknowledged" => cash_cancel_replay_event(&event, envelope, replay)?,
                _ => return Err(ResultValidationError("unsupported cash financial event".into())),
            };
            let cash_before=wallet.cash();
            let settlement=event.corporate_action.as_ref().filter(|action|action.kind=="dividend_simulated_settlement");
            let position_before = replay.position();
            let before_cycle = position_before.cycle_id;
            let before_cycle_count=replay.retention_memory_counts().4;
            let receivable_before = replay.receivable_atoms();
            let market_before = replay.position_market_value();
            let (_, postings) = replay.apply_with_postings(action).map_err(cash_validation_error)?;
            let position_after = replay.position();
            let market_after = replay.position_market_value();
            let carrying_value = |position: &crate::cash_quantity::PositionSnapshot, market: Option<i64>| {
                market.map(i128::from).unwrap_or_else(|| {
                    i128::from(position.quantity.signum()) * i128::from(position.gross_basis)
                })
            };
            // Derive the minimum from sealed event type and observed replay
            // balances. A missing builder result cannot lower this minimum.
            let economic_change = cash_before != wallet.cash()
                || position_before.quantity != position_after.quantity
                || position_before.gross_basis != position_after.gross_basis
                || position_before.entry_fee_pool != position_after.entry_fee_pool
                || position_before.realized != position_after.realized
                || receivable_before != replay.receivable_atoms()
                || carrying_value(&position_before, market_before)
                    != carrying_value(&position_after, market_after)
                || (event.event_kind == "mark" && market_before.is_none() && market_after.is_some());
            sink.verify_postings(&event, postings.as_ref(), economic_change).map_err(cash_validation_error)?;
            replay_holdings.insert(config.identity.instrument.clone(), position_after.quantity);
            let after_cycle_count=replay.retention_memory_counts().4;
            if margin.is_some() {
                let projection=projections.get(&event.event_id).and_then(|v|v.as_ref()).ok_or_else(||ResultValidationError("stock event projection missing".into()))?;
                if projection.get("stock_margin")!=wallet.stock_margin_snapshot().map_err(cash_validation_error)?.as_ref() {return Err(ResultValidationError("stock shared margin snapshot differs from independent replay".into()));}
                if let Some(reserve)=new_stock_reserve {stock_reservations.insert(order_id()?,reserve);}
                if event.event_kind=="fill" || event.event_kind=="cancel_acknowledged" {
                    let reserve=stock_reservations.get_mut(&order_id()?).ok_or_else(||ResultValidationError("stock terminal reservation missing".into()))?;
                    let order=replay.order(&order_id()?).ok_or_else(||ResultValidationError("stock replay order missing".into()))?;
                    if order.remaining==0 {reserve.cash=0;reserve.margin=0;}
                    else if event.event_kind=="fill" {
                        let q=number(&event.quantity_decimal)? as i128;let requested=order.requested as i128;
                        reserve.cash-=i64::try_from(reserve.cash as i128*q/requested).map_err(cash_validation_error)?;
                        reserve.margin-=i64::try_from(reserve.margin as i128*q/requested).map_err(cash_validation_error)?;
                    }
                }
                let mut cash_reserve=0i64;let mut risk_reserve=0i64;
                for reserve in stock_reservations.values().filter(|v|v.symbol==config.identity.instrument) {cash_reserve=cash_reserve.checked_add(reserve.cash).ok_or_else(||ResultValidationError("stock cash reserve sum overflow".into()))?;risk_reserve=risk_reserve.checked_add(reserve.margin).ok_or_else(||ResultValidationError("stock risk reserve sum overflow".into()))?;}
                wallet.reserve(&config.identity.instrument,cash_reserve).map_err(cash_validation_error)?;wallet.reserve_stock_risk(&config.identity.instrument,risk_reserve).map_err(cash_validation_error)?;
            }
            if portfolio.is_some() {
                let projection=projections.get(&event.event_id).and_then(|value|value.as_ref());
                if after_cycle_count!=before_cycle_count {
                    let projection=projection.ok_or_else(||ResultValidationError("cash closed cycle projection missing".into()))?;
                    if after_cycle_count!=before_cycle_count+1 || projection["completed"]!=true || projection["instrument"].as_str()!=Some(config.identity.instrument.as_str())
                        || projection["closed_cycle_id"].as_str()!=before_cycle.map(|id|id.to_string()).as_deref() {
                        return Err(ResultValidationError("cash visible closed cycle identity/count differs".into()));
                    }
                } else if projection.is_some_and(|projection|!projection["closed_cycle_id"].is_null()) {
                    return Err(ResultValidationError("cash unexpected closed cycle projection".into()));
                }
            }
            if let Some((quantity,credit,basis,fee,old_basis,old_fee,old_realized))=expected_split_resolution {
                let after=replay.snapshot();
                if after.position.quantity as i128!=quantity || wallet.cash() as i128-cash_before as i128!=credit
                    || after.position.gross_basis as i128!=old_basis-basis || after.position.entry_fee_pool as i128!=old_fee-fee
                    || after.position.realized as i128!=old_realized+credit-basis-fee {
                    return Err(ResultValidationError("split quantity/cash/basis/fee resolution differs".into()));
                }
            }
            if let Some(action)=settlement {
                let credit=wallet.cash().checked_sub(cash_before).ok_or_else(||ResultValidationError("settlement credit overflow".into()))?;
                if settled_parents.insert(action.source_action_id.clone(),(config.identity.instrument.clone(),credit,global_time)).is_some() {return Err(ResultValidationError("duplicate settled reinvestment parent".into()));}
            }
            if event.event_kind=="cancel_acknowledged" {pending_sells.remove(&order_id()?);}
            if event.event_kind == "mark" {
                let row = marks.get(event.event_id.as_str()).ok_or_else(|| ResultValidationError("cash mark projection missing".into()))?;
                let source = sources.get(&row.source_row_id).ok_or_else(|| ResultValidationError("cash mark raw source missing".into()))?;
                let mark = number(&row.mark_price_atoms)?;
                let raw = if crate::market_data_kernel::stock_share_units::restores(&stock_policies[&config.identity.instrument]) {
                    let original=stock.get(&row.source_row_id).ok_or_else(||ResultValidationError("restored mark original missing".into()))?;
                    let factor=stock_factors.factor(&original.symbol,&original.session_label,&original.basis_asof).map_err(cash_validation_error)?;
                    crate::market_data_kernel::stock_share_units::price_atoms(original.quote_close,factor,i64::from(config.scales.price_scale),config.scales.price_increment).map_err(cash_validation_error)?
                } else {validated_cash_source_atoms(source.close,&config.scales,!stock.is_empty())?};
                let state = replay.snapshot();
                let value = if state.position.quantity == 0 { 0 } else {
                    if margin.is_some() {crate::stock_margin::signed_value(mark, state.position.quantity, &config.scales).map_err(cash_validation_error)?} else {price_quantity_to_money(mark, state.position.quantity, &config.scales).map_err(cash_validation_error)?}
                };
                if row.source_identity != price_identity || mark != raw || row.price_basis != "raw_tradable" || row.currency != config.identity.base_currency
                    || number(&row.event_time_ns)? != parse_utc_nanos(&source.event_timestamp).map_err(cash_validation_error)?
                    || number(&row.available_time_ns)? != parse_utc_nanos(&source.available_timestamp).map_err(cash_validation_error)?
                    || number(&row.cash_atoms)? != state.cash || number(&row.position_quantity_atoms)? != state.position.quantity
                    || number(&row.position_basis_atoms)? != state.position.gross_basis
                    || number(&row.entry_fee_pool_atoms)? != state.position.entry_fee_pool
                    || number(&row.unrealized_atoms)? != (if state.position.quantity<0 && margin.is_some() {state.position.gross_basis-value.checked_abs().ok_or_else(||ResultValidationError("short value overflow".into()))?-state.position.entry_fee_pool}else{value-state.position.gross_basis-state.position.entry_fee_pool})
                    || number(&row.market_value_atoms)? != value
                    || number(&row.receivable_atoms)? != state.corporate_action_receivable_atoms
                    || number(&row.nav_atoms)? != wallet.equity().map_err(cash_validation_error)? {
                    return Err(ResultValidationError("cash NAV/source/position differs from independent reducer replay".into()));
                }
                stock_mark_sessions.insert(config.identity.instrument.clone(),source.session_label.clone());
                if wallet.stock_policy().map_err(cash_validation_error)?.is_some_and(|p|p.borrow_bps>0) && stock_close_seen.insert((config.identity.instrument.clone(),source.session_label.clone())) && state.position.quantity<0 {stock_borrow_due.insert((config.identity.instrument.clone(),source.session_label.clone()));}
                mark_count += 1;
                if let Some(global) = global_marks.get(event.event_id.as_str()) {
                    let positions = global.positions.as_ref().and_then(Value::as_object).ok_or_else(||ResultValidationError("portfolio positions projection missing".into()))?;
                    if positions.len() != replays.len() || number(&global.cash_atoms)? != wallet.cash() || number(&global.nav_atoms)? != wallet.equity().map_err(cash_validation_error)? || number(&global.receivable_atoms)? != wallet.receivable().map_err(cash_validation_error)? {
                        return Err(ResultValidationError("portfolio global cash/NAV/coverage differs from independent replay".into()));
                    }
                    for (symbol, reducer) in &replays {
                        let position=positions.get(symbol).ok_or_else(||ResultValidationError("portfolio instrument projection missing".into()))?;
                        let state=reducer.snapshot();
                        let crate::cash_quantity::ValuationSnapshot::Available {market_value,unrealized,..}=state.valuation else{return Err(ResultValidationError("portfolio replay valuation unavailable".into()));};
                        for (key, expected) in [("quantity_atoms",state.position.quantity),("basis_atoms",state.position.gross_basis),("entry_fee_pool_atoms",state.position.entry_fee_pool),("realized_pnl_atoms",state.position.realized),("market_value_atoms",market_value),("unrealized_atoms",unrealized),("receivable_atoms",state.corporate_action_receivable_atoms)] {
                            if position[key].as_str()!=Some(expected.to_string().as_str()) {return Err(ResultValidationError("portfolio instrument state differs from independent replay".into()));}
                        }
                    }
                    if !reference_directions.is_empty() {
                        let expected=reference_directions.get(&source.session_label);
                        if expected.is_none_or(|d|d.weight.is_none()) && positions.values().any(|p|p["quantity_atoms"].as_str()!=Some("0")) {return Err(ResultValidationError("stock missing reference/NoAction session retains position".into()));}
                    }
                    if !stock_borrow_due.is_empty() {return Err(ResultValidationError("held short session borrow event missing".into()));}
                    last_completed_nav=wallet.equity().map_err(cash_validation_error)?;
                    if let Some(book)=&tranches {
                        book.reconcile(&source.session_label,global.positions.as_ref().unwrap(),&config.scales,config.initial_cash,
                            wallet.cash(),last_completed_nav).map_err(cash_validation_error)?;
                    }
                    global_mark_count += 1;
                }
            }
        }
        cursor = page.last().unwrap().cursor;
    }
    if !interest_due.is_empty() { return Err(ResultValidationError("cash interest event missing".into())); }
    if global_mark_count != global_marks.len() {return Err(ResultValidationError("portfolio common session coverage differs".into()));}
    let state = replays.get(&config.identity.instrument).ok_or_else(|| ResultValidationError("cash terminal instrument missing".into()))?.snapshot();
    if let Some((_, terminals, _, _)) = portfolio {
        for (symbol, expected) in terminals {
            let actual = replays.get(symbol).ok_or_else(|| ResultValidationError("cash terminal position missing".into()))?.snapshot();
            if !cash_terminals_match(&actual, expected) {
                return Err(ResultValidationError("cash portfolio terminal differs".into()));
            }
        }
    }
    if state.cash != terminal.cash || state.position.quantity != terminal.position.quantity
        || state.position.gross_basis != terminal.position.gross_basis || state.position.entry_fee_pool != terminal.position.entry_fee_pool
        || state.corporate_action_receivable_atoms != terminal.corporate_action_receivable_atoms
        || state.position.realized != terminal.position.realized || mark_count != rows.len() || fill_count != lineage.len()
        || rows.is_empty() { return Err(ResultValidationError("cash terminal/source coverage differs".into())); }
    let mut identity = serde_json::json!({"request_hash":request_hash,"source_hash":source_hash,"financial_digest":financial_digest,
        "identity":config.identity,"terminal_cash":state.cash,"terminal_quantity":state.position.quantity,
        "nav":rows.iter().map(|r|serde_json::json!([r.source_row_id,r.nav_atoms,r.cash_atoms,r.position_quantity_atoms])).collect::<Vec<_>>()});
    if let Some((_, terminals, _, _)) = portfolio {
        identity["positions"] = serde_json::json!(terminals.iter().map(|(symbol, state)| (symbol, serde_json::json!({"quantity":state.position.quantity,"basis":state.position.gross_basis,"fees":state.position.entry_fee_pool,"receivable":state.corporate_action_receivable_atoms,"realized":state.position.realized}))).collect::<BTreeMap<_,_>>());
    }
    Ok(ResultValidationReport { schema_version:RESULT_VALIDATION_SCHEMA_VERSION.into(),status:"valid".into(),result_schema_version:"cash_account_result.v1".into(),
        result_hash:format!("{:x}",Sha256::digest(serde_jcs::to_vec(&identity).map_err(cash_validation_error)?)),
        table_row_counts:BTreeMap::from([("valuation_series".into(),mark_count),("fill_lineage".into(),fill_count)]),
        checks:["canonical_financial_events","independent_cash_position_replay","raw_source_fill_time_price_cost","raw_source_nav_marks","terminal_account_and_projection"].into_iter()
            .map(|s|ResultValidationCheck{check_id:s.into(),status:ResultCheckStatus::Passed,message:"Checked against exact events and sealed raw source".into()}).collect(),
        errors:vec![],warnings:if margin.is_some() {vec![]}else{vec!["Order reservation/cancellation replay is not included; financial position and cash replay are included".into()]} })
}


fn validate_stock_reference_clock(target:&Value,available:i64,native_admitted:i64)->Result<(),ResultValidationError> {
    let clock=|key:&str|target[key].as_str().ok_or_else(||ResultValidationError("stock reservation clock missing".into()))?.parse::<i64>().map_err(cash_validation_error);
    let prepared=clock("prepared_at")?;let admitted=clock("admitted_at")?;let activation=clock("activation_at")?;
    if clock("reference_available_at")?!=available || available>prepared || prepared>admitted || admitted>activation || admitted!=native_admitted {
        return Err(ResultValidationError("stock reservation reference/admission clocks differ".into()));
    }
    Ok(())
}

#[derive(Clone)]
struct StockReplayReservation {symbol:String,cash:i64,margin:i64}
fn stock_replay_reservation(replay:&crate::cash_quantity::CashQuantityReducer,cost:&crate::cash_execution_matcher::DeterministicExecutionCost,side:crate::cash_quantity::Side,q:i64,reference_price:Option<i64>)->Result<StockReplayReservation,ResultValidationError> {
 use crate::cash_quantity::{price_quantity_to_money,Side};
 let w=replay.wallet();let p=w.stock_policy().map_err(cash_validation_error)?.ok_or_else(||ResultValidationError("stock policy missing".into()))?;let scales=replay.config_scales();let pos=replay.position();
 let price=crate::cash_execution_matcher::effective_price(reference_price.or_else(||replay.position_mark()).ok_or_else(||ResultValidationError("stock order reference missing".into()))?,side,cost.slippage.bps,scales.price_increment).map_err(cash_validation_error)?;
 let gross=price_quantity_to_money(price,q,&scales).map_err(cash_validation_error)?;let fee=crate::cash_execution_matcher::fill_fee(price,q,&scales,&cost.fee).map_err(cash_validation_error)?;
 let reducing=pos.quantity!=0 && pos.quantity.signum()!=if side==Side::Buy {1}else{-1};
 if reducing && q>pos.quantity.checked_abs().ok_or_else(||ResultValidationError("stock order sign overflow".into()))? {return Err(ResultValidationError("stock order crosses cycle zero".into()));}
 let release=if reducing && pos.quantity<0 {if q==-pos.quantity {pos.gross_basis}else{i64::try_from(pos.gross_basis as i128*q as i128/(-pos.quantity) as i128).map_err(cash_validation_error)?}}else{0};
 let cash=if side==Side::Buy {gross.checked_add(fee).and_then(|v|v.checked_sub(release)).ok_or_else(||ResultValidationError("stock cash reserve overflow".into()))?.max(0)}else{if reducing {0}else{fee}};
 let risk=if reducing {0}else{p.requirement(gross,false).map_err(cash_validation_error)?.checked_add(fee).ok_or_else(||ResultValidationError("stock risk reserve overflow".into()))?};
 let available=w.equity().map_err(cash_validation_error)?.checked_sub(p.requirement(w.gross_exposure().map_err(cash_validation_error)?,false).map_err(cash_validation_error)?).and_then(|v|v.checked_sub(w.risk_reserved().ok()?)).ok_or_else(||ResultValidationError("stock available margin overflow".into()))?.max(0);
 Ok(StockReplayReservation{symbol:pos.symbol,cash:cash.min(w.free_cash().map_err(cash_validation_error)?),margin:risk.min(available)})
}

pub(crate) fn cash_terminals_match(actual: &crate::cash_quantity::ReducerSnapshot, expected: &crate::cash_quantity::ReducerSnapshot) -> bool {
    let mut actual_position=actual.position.clone();let mut expected_position=expected.position.clone();
    actual_position.closed_cycles.clear();expected_position.closed_cycles.clear();
    actual.cash==expected.cash && actual_position==expected_position && actual.closed_cycle_count==expected.closed_cycle_count
        && actual.corporate_action_receivable_atoms==expected.corporate_action_receivable_atoms && actual.stock_margin==expected.stock_margin
}

pub(crate) fn cash_cancel_replay_event(event: &crate::cash_quantity::cash_event_sink::CashFinancialEventV1, envelope: crate::cash_quantity::EventEnvelope, replay: &crate::cash_quantity::CashQuantityReducer) -> Result<crate::cash_quantity::ReducerEvent, ResultValidationError> {
    let id=event.order_id.clone().ok_or_else(||ResultValidationError("cash cancel order identity missing".into()))?;
    let state=replay.snapshot();let order=state.orders.iter().find(|order|order.order_id==id).ok_or_else(||ResultValidationError("cash cancel order missing".into()))?;
    let quantity=event.quantity_decimal.parse::<i64>().map_err(cash_validation_error)?;
    if quantity!=order.remaining || event.side!=format!("{:?}",order.side) {return Err(ResultValidationError("cash cancel original quantity/side differs".into()));}
    match event.event_kind.as_str() {
        "cancel_requested"=>Ok(crate::cash_quantity::ReducerEvent::CancelRequested{envelope,order_id:id}),
        "cancel_acknowledged"=>Ok(crate::cash_quantity::ReducerEvent::CancelAcknowledged{envelope,order_id:id}),
        _=>Err(ResultValidationError("cash cancel event kind invalid".into())),
    }
}

fn cash_validation_error(error: impl std::fmt::Debug) -> ResultValidationError { ResultValidationError(format!("cash account projection: {error:?}")) }

#[cfg(test)]
mod cash_projection_tests {
    use super::*;
    #[test]
    fn stock_frozen_reference_close_is_independent_of_destination_mark() {
        let scales=crate::cash_quantity::ScaleSpec{money_scale:2,price_scale:2,quantity_scale:0,money_increment:1,price_increment:1,quantity_increment:1};
        let reference=SourceBar{stream_id:"daily".into(),external_execution_sequence:0,
            bar_open_timestamp:"2024-01-02T13:30:00Z".into(),event_timestamp:"2024-01-02T20:00:00Z".into(),available_timestamp:"2024-01-02T20:00:00Z".into(),
            session_label:"2024-01-02".into(),open:100.0,high:100.0,low:100.0,close:100.0,volume:100.0};
        let stock=BTreeMap::new();
        let factors=crate::market_data_kernel::stock_share_units::FactorIndex::new_for_symbols(&stock,&BTreeSet::new()).unwrap();
        let price=stock_frozen_reference_price("reference",&reference,"TEST",&stock,&serde_json::Value::Null,&factors,&scales).unwrap();
        let quantity=crate::cash_execution_matcher::derive_quantity(100_000,1,price,&scales).unwrap();
        assert_eq!(quantity,10);
        assert_ne!(quantity,crate::cash_execution_matcher::derive_quantity(100_000,1,20_000,&scales).unwrap());
    }
    #[test]
    fn stock_reservation_reference_uses_completed_price_and_rejects_future_clock() {
        use crate::cash_quantity::*;
        let config=ReducerConfig{initial_cash:1_000_000,scales:ScaleSpec{money_scale:2,price_scale:2,quantity_scale:0,money_increment:1,price_increment:1,quantity_increment:1},
            identity:ReducerIdentity{execution_id:"t".into(),candidate_id:"t".into(),account_id:"t".into(),strategy_id:"t".into(),base_currency:"USD".into(),instrument:"TEST".into()}};
        let mut replay=CashQuantityReducer::new(config.clone()).unwrap();
        replay.wallet().enable_stock_margin(crate::stock_margin::StockMarginPolicy::parse(&serde_json::json!({"schema_version":"stock_margin_policy.v1","initial_margin_ratio":1.0,"maintenance_margin_ratio":0.25,"short_sale_proceeds":"restricted","short_borrow_rate_annual":0.0,"borrow_day_count":252,"borrow_clock":"held_short_each_financial_session_close","borrow_availability":"assumed_available","borrow_cost_status":"not_modeled_zero_input"})).unwrap()).unwrap();
        replay.apply(ReducerEvent::Mark{envelope:EventEnvelope{event_id:"destination".into(),effective_time:20,sequence:0,identity:config.identity},price:Some(20_000)}).unwrap();
        let cost=crate::cash_execution_matcher::DeterministicExecutionCost::zero();
        let actual=stock_replay_reservation(&replay,&cost,Side::Buy,10,Some(10_000)).unwrap();
        assert_eq!((actual.cash,actual.margin),(100_000,100_000));
        assert_eq!(stock_replay_reservation(&replay,&cost,Side::Buy,10,None).unwrap().cash,200_000);
        let target=serde_json::json!({"reference_available_at":"10","prepared_at":"11","admitted_at":"20","activation_at":"20"});
        assert!(validate_stock_reference_clock(&target,10,20).is_ok());
        assert!(validate_stock_reference_clock(&target,21,20).is_err());
        assert!(validate_stock_reference_clock(&target,10,19).is_err());
    }
    #[test]
    fn cash_projection_rejects_wrong_nav() {
        use crate::cash_quantity::*;
        use crate::cash_quantity::cash_event_sink::*;
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("events.sqlite3");
        let config = ReducerConfig { initial_cash:10000, scales:ScaleSpec{money_scale:2,price_scale:2,quantity_scale:0,money_increment:1,price_increment:1,quantity_increment:1},
            identity:ReducerIdentity{execution_id:"test".into(),candidate_id:"test".into(),account_id:"test".into(),strategy_id:"test".into(),base_currency:"USD".into(),instrument:"TEST".into()} };
        let context = CanonicalContext{model_key:"cash_quantity.v230".into(),source_key:"cash_quantity.reducer".into(),currency_key:"USD".into(),
            cost_policy_key:"reducer.fee.input".into(),reservation_policy_key:"reducer.none".into(),account_state_key:"test:10000".into(),scales_key:"2:2:0:1:1:1".into()};
        let time = parse_utc_nanos("2024-01-02T20:00:00Z").unwrap();
        let mut reducer = CashQuantityReducer::new_with_sink(config.clone(),CashEventSink::open(&path,RetentionMode::Full).unwrap()).unwrap();
        reducer.apply(ReducerEvent::Mark{envelope:EventEnvelope{event_id:"mark".into(),effective_time:time,sequence:0,identity:config.identity.clone()},price:Some(10000)}).unwrap();
        let terminal = reducer.snapshot(); drop(reducer);
        let sources = BTreeMap::from([("source".into(),SourceBar{stream_id:"daily".into(),external_execution_sequence:0,
            bar_open_timestamp:"2024-01-02T13:30:00Z".into(),event_timestamp:"2024-01-02T20:00:00Z".into(),available_timestamp:"2024-01-02T20:00:00Z".into(),
            session_label:"2024-01-02".into(),open:100.0,high:100.0,low:100.0,close:100.0,volume:100.0})]);
        let mut row = crate::cash_financial_artifact_writer::CashValuationSeriesRow{positions:None,stable_mark_event_id:"mark".into(),source_row_id:"source".into(),source_identity:"raw".into(),
            event_time_ns:time.to_string(),available_time_ns:time.to_string(),sequence_decimal:"0".into(),mark_price_atoms:"10000".into(),cash_atoms:"10000".into(),
            position_quantity_atoms:"0".into(),position_basis_atoms:"0".into(),entry_fee_pool_atoms:"0".into(),market_value_atoms:"0".into(),receivable_atoms:"0".into(),unrealized_atoms:"0".into(),nav_atoms:"10000".into(),
            currency:"USD".into(),currency_source_identity:"currency".into(),price_scale:"2".into(),price_basis:"raw_tradable".into(),corporate_action_status:"none".into()};
        let cost=crate::cash_execution_matcher::DeterministicExecutionCost::zero();
        assert!(validate_cash_account_projection(config.clone(),&context,&cost,&path,&sources,&[row.clone()],&[],&terminal,"sourcehash","requesthash","digest","raw",&BTreeMap::new(),false,None,None,None,None,None).is_ok());
        row.nav_atoms="10001".into();
        assert!(validate_cash_account_projection(config,&context,&cost,&path,&sources,&[row],&[],&terminal,"sourcehash","requesthash","digest","raw",&BTreeMap::new(),false,None,None,None,None,None).unwrap_err().0.contains("NAV/source/position"));
    }

    #[test]
    fn multi_symbol_dividend_simulated_settlement_validates_against_owning_instrument_bar() {
        use crate::cash_quantity::*;
        use crate::cash_quantity::cash_event_sink::*;
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("multi_div.sqlite3");
        let scales = ScaleSpec {
            money_scale: 2,
            price_scale: 2,
            quantity_scale: 0,
            money_increment: 1,
            price_increment: 1,
            quantity_increment: 1,
        };
        let id_for = |sym: &str| ReducerIdentity {
            execution_id: "exec-div".into(),
            candidate_id: "cand-div".into(),
            account_id: "acct-div".into(),
            strategy_id: "strat-div".into(),
            base_currency: "USD".into(),
            instrument: sym.into(),
        };
        let cfg_a = ReducerConfig {
            initial_cash: 10_000,
            scales: scales.clone(),
            identity: id_for("AAA"),
        };
        let cfg_b = ReducerConfig {
            initial_cash: 10_000,
            scales: scales.clone(),
            identity: id_for("BBB"),
        };
        let context = CanonicalContext {
            model_key: "cash_quantity.v230".into(),
            source_key: "cash_quantity.reducer".into(),
            currency_key: "USD".into(),
            cost_policy_key: "reducer.fee.input".into(),
            reservation_policy_key: "reducer.none".into(),
            account_state_key: "acct-div:10000".into(),
            scales_key: "2:2:0:1:1:1".into(),
        };
        let settlement_policy = serde_json::json!({
            "schema_version": "dividend_settlement_policy.v2",
            "kind": "simulated_after_ex_date",
            "delay_calendar_days": 1
        });
        let ex_open_b = parse_utc_nanos("2024-01-02T14:30:00Z").unwrap();
        let settle_open_b = parse_utc_nanos("2024-01-03T14:30:00Z").unwrap();
        let close_b = parse_utc_nanos("2024-01-03T21:00:00Z").unwrap();

        let sink = std::sync::Arc::new(std::sync::Mutex::new(
            CashEventSink::open_with_context(&path, RetentionMode::Full, context.clone()).unwrap(),
        ));
        let wallet = crate::cash_wallet::CashWallet::new(10_000, "USD".into(), &scales).unwrap();
        let mut red_a = CashQuantityReducer::new(cfg_a.clone()).unwrap();
        red_a.attach_shared_account(wallet.clone(), Some(sink.clone())).unwrap();
        let mut red_b = CashQuantityReducer::new(cfg_b.clone()).unwrap();
        red_b.attach_shared_account(wallet.clone(), Some(sink.clone())).unwrap();

        // Recognize BBB dividend at 2024-01-02T14:30:00Z (0 shares -> 0 amount, exercises full validator path)
        // and settle BBB dividend at 2024-01-03T14:30:00Z while AAA has an EARLIER open time (09:00:00Z)
        // on the same session_label "2024-01-03" so an unfiltered sources.values().find() picks AAA and fails!
        let ex_action: CorporateActionPayloadV1 = serde_json::from_value(serde_json::json!({
            "kind": "dividend_receivable",
            "source_action_id": "bbb-day1::dividend_exdate",
            "source_row_id": "bbb-day1",
            "per_share_money_atoms": "100",
            "per_share_money_scale": 2,
            "split_numerator": 0,
            "split_denominator": 0,
            "eligible_quantity_atoms": "0",
            "corporate_action_knowledge": "assumed_at_effective_open",
            "settlement_policy": settlement_policy,
        }))
        .unwrap();
        let settle_action: CorporateActionPayloadV1 = serde_json::from_value(serde_json::json!({
            "kind": "dividend_simulated_settlement",
            "source_action_id": "bbb-day1::dividend_simulated_settlement",
            "parent_action_id": "bbb-day1::dividend_exdate",
            "source_row_id": "bbb-day1",
            "per_share_money_atoms": null,
            "per_share_money_scale": 0,
            "split_numerator": 0,
            "split_denominator": 0,
            "eligible_quantity_atoms": "0",
            "settlement_money_atoms": "0",
            "corporate_action_knowledge": "assumed_at_effective_open",
            "settlement_policy": settlement_policy,
            "simulated_settlement": {
                "schema_version": "simulated_dividend_settlement.v1",
                "settlement_source": "simulation_policy_not_provider_payment",
                "delay_calendar_days": 1,
                "due_calendar_date": "2024-01-03",
                "effective_session_label": "2024-01-03",
                "effective_time_ns": settle_open_b
            }
        }))
        .unwrap();
        red_b
            .apply(ReducerEvent::CorporateAction {
                envelope: EventEnvelope {
                    event_id: "bbb-div-ex".into(),
                    effective_time: ex_open_b,
                    sequence: 1,
                    identity: cfg_b.identity.clone(),
                },
                action: ex_action,
            })
            .unwrap();
        red_b
            .apply(ReducerEvent::CorporateAction {
                envelope: EventEnvelope {
                    event_id: "bbb-div-settle".into(),
                    effective_time: settle_open_b,
                    sequence: 2,
                    identity: cfg_b.identity.clone(),
                },
                action: settle_action,
            })
            .unwrap();
        red_b
            .apply(ReducerEvent::Mark {
                envelope: EventEnvelope {
                    event_id: "bbb-mark".into(),
                    effective_time: close_b,
                    sequence: 3,
                    identity: cfg_b.identity.clone(),
                },
                price: Some(10_000),
            })
            .unwrap();
        let term_a = red_a.snapshot();
        let term_b = red_b.snapshot();
        drop(red_a);
        drop(red_b);
        drop(sink);

        // AAA sorts BEFORE BBB in BTreeMap and has a DIFFERENT bar_open_timestamp on 2024-01-03!
        let sources = BTreeMap::from([
            (
                "aaa-day2".into(),
                SourceBar {
                    stream_id: "daily".into(),
                    external_execution_sequence: 0,
                    bar_open_timestamp: "2024-01-03T09:00:00Z".into(),
                    event_timestamp: "2024-01-03T15:00:00Z".into(),
                    available_timestamp: "2024-01-03T15:00:00Z".into(),
                    session_label: "2024-01-03".into(),
                    open: 50.0,
                    high: 50.0,
                    low: 50.0,
                    close: 50.0,
                    volume: 100.0,
                },
            ),
            (
                "bbb-day1".into(),
                SourceBar {
                    stream_id: "daily".into(),
                    external_execution_sequence: 0,
                    bar_open_timestamp: "2024-01-02T14:30:00Z".into(),
                    event_timestamp: "2024-01-02T21:00:00Z".into(),
                    available_timestamp: "2024-01-02T21:00:00Z".into(),
                    session_label: "2024-01-02".into(),
                    open: 100.0,
                    high: 100.0,
                    low: 100.0,
                    close: 100.0,
                    volume: 100.0,
                },
            ),
            (
                "bbb-day2".into(),
                SourceBar {
                    stream_id: "daily".into(),
                    external_execution_sequence: 1,
                    bar_open_timestamp: "2024-01-03T14:30:00Z".into(),
                    event_timestamp: "2024-01-03T21:00:00Z".into(),
                    available_timestamp: "2024-01-03T21:00:00Z".into(),
                    session_label: "2024-01-03".into(),
                    open: 100.0,
                    high: 100.0,
                    low: 100.0,
                    close: 100.0,
                    volume: 100.0,
                },
            ),
        ]);
        let stock = BTreeMap::from([
            (
                "aaa-day2".into(),
                crate::market_data_kernel::StockBasisRow {
                    source_row_id: "aaa-day2".into(),
                    symbol: "AAA".into(),
                    session_label: "2024-01-03".into(),
                    scope: "execution_parent".into(),
                    source_basis: "raw_tradable".into(),
                    basis_asof: "2024-01-03".into(),
                    quote_open: 50.0,
                    quote_high: 50.0,
                    quote_low: 50.0,
                    quote_close: 50.0,
                    quote_volume: 100.0,
                    adj_close: Some(50.0),
                    dividends: Some(0.0),
                    stock_splits: Some(0.0),
                },
            ),
            (
                "bbb-day1".into(),
                crate::market_data_kernel::StockBasisRow {
                    source_row_id: "bbb-day1".into(),
                    symbol: "BBB".into(),
                    session_label: "2024-01-02".into(),
                    scope: "execution_parent".into(),
                    source_basis: "raw_tradable".into(),
                    basis_asof: "2024-01-03".into(),
                    quote_open: 100.0,
                    quote_high: 100.0,
                    quote_low: 100.0,
                    quote_close: 100.0,
                    quote_volume: 100.0,
                    adj_close: Some(100.0),
                    dividends: Some(1.0),
                    stock_splits: Some(0.0),
                },
            ),
            (
                "bbb-day2".into(),
                crate::market_data_kernel::StockBasisRow {
                    source_row_id: "bbb-day2".into(),
                    symbol: "BBB".into(),
                    session_label: "2024-01-03".into(),
                    scope: "execution_parent".into(),
                    source_basis: "raw_tradable".into(),
                    basis_asof: "2024-01-03".into(),
                    quote_open: 100.0,
                    quote_high: 100.0,
                    quote_low: 100.0,
                    quote_close: 100.0,
                    quote_volume: 100.0,
                    adj_close: Some(100.0),
                    dividends: Some(0.0),
                    stock_splits: Some(0.0),
                },
            ),
        ]);
        let mark_row = crate::cash_financial_artifact_writer::CashValuationSeriesRow {
            positions: None,
            stable_mark_event_id: "bbb-mark".into(),
            source_row_id: "bbb-day2".into(),
            source_identity: "raw".into(),
            event_time_ns: close_b.to_string(),
            available_time_ns: close_b.to_string(),
            sequence_decimal: "3".into(),
            mark_price_atoms: "10000".into(),
            cash_atoms: "10000".into(),
            position_quantity_atoms: "0".into(),
            position_basis_atoms: "0".into(),
            entry_fee_pool_atoms: "0".into(),
            market_value_atoms: "0".into(),
            receivable_atoms: "0".into(),
            unrealized_atoms: "0".into(),
            nav_atoms: "10000".into(),
            currency: "USD".into(),
            currency_source_identity: "currency".into(),
            price_scale: "2".into(),
            price_basis: "raw_tradable".into(),
            corporate_action_status: "none".into(),
        };
        let configs = BTreeMap::from([("AAA".into(), cfg_a.clone()), ("BBB".into(), cfg_b.clone())]);
        let terminals = BTreeMap::from([("AAA".into(), term_a), ("BBB".into(), term_b.clone())]);
        let cost = crate::cash_execution_matcher::DeterministicExecutionCost::zero();
        validate_cash_account_projection(
            cfg_b,
            &context,
            &cost,
            &path,
            &sources,
            &[mark_row],
            &[],
            &term_b,
            "sourcehash",
            "requesthash",
            "digest",
            "raw",
            &stock,
            false,
            Some(&settlement_policy),
            Some((&configs, &terminals, &[], &BTreeMap::new())),
            None,
            None, None,
        )
        .expect("multi-symbol dividend settlement must validate against owning instrument bar");
    }
}

#[derive(Debug, Error, PartialEq)]
#[error("result validation failed: {0}")]
pub struct ResultValidationError(pub String);

pub struct ResultTableView<'a> {
    pub result_schema_version: &'a str,
    pub equity_curve: &'a [BTreeMap<String, Value>],
    pub execution_equity_curve: &'a [BTreeMap<String, Value>],
    pub holdings: &'a [BTreeMap<String, Value>],
    pub rebalance_audit: &'a [BTreeMap<String, Value>],
    pub rebalance_trades: &'a [BTreeMap<String, Value>],
    pub risk_gate_events: &'a [BTreeMap<String, Value>],
    pub settlements: &'a [BTreeMap<String, Value>],
    pub asset_ledger: Option<crate::trade_ledger::LedgerTableView<'a>>,
}

pub struct BarTimeValidationContext<'a> {
    pub expected_bar_time_contract_id: &'a str,
    pub expected_bar_time_contract_hash: &'a str,
    pub expected_stream_graph_hash: &'a str,
    pub expected_execution_stream_id: &'a str,
    pub expected_decision_stream_id: &'a str,
    pub execution_bars: &'a [SourceBar],
    pub expected_decisions: &'a [BarTimeExpectedDecisionEvidence],
    pub trusted_actions: &'a [BarTimeTrustedActionEvidence],
    pub rebalance_audit: &'a [BTreeMap<String, Value>],
    pub rebalance_trades: &'a [BTreeMap<String, Value>],
}

pub struct BarTimeSourceValidationContext<'a> {
    pub expected_bar_time_contract_id: &'a str,
    pub expected_bar_time_contract_hash: &'a str,
    pub expected_stream_graph_hash: &'a str,
    pub expected_execution_stream_id: &'a str,
    pub expected_decision_stream_id: &'a str,
    pub execution_bars: &'a [SourceBar],
    pub expected_decisions: &'a [BarTimeExpectedDecisionEvidence],
    pub trusted_actions: &'a [BarTimeTrustedActionEvidence],
    pub rebalance_audit: &'a dyn ResultRowSource,
    pub rebalance_trades: &'a dyn ResultRowSource,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct BarTimeExpectedAggregationLineage {
    pub stream_id: String,
    pub parent_stream_id: String,
    pub parent_bar_count: usize,
    pub external_source_bar_count: usize,
    pub source_first_external_execution_sequence: u64,
    pub source_last_external_execution_sequence: u64,
    pub partial: bool,
}

#[derive(Debug, Clone)]
pub struct BarTimeExpectedDecisionEvidence {
    pub symbol: String,
    pub decision_index: usize,
    pub decision_id: String,
    pub decision_bar_open_time: String,
    pub decision_event_time: String,
    pub decision_available_time: String,
    pub source_count: usize,
    pub source_first_external_execution_sequence: u64,
    pub decision_source_sequence: u64,
    pub next_execution_index: Option<usize>,
    pub aggregation_lineage: Vec<BarTimeExpectedAggregationLineage>,
    pub expected_signal_action: Option<String>,
}

#[derive(Debug, Clone)]
pub struct BarTimeTrustedActionEvidence {
    pub action_id: String,
    pub action: String,
    pub status: String,
    pub reason: Option<String>,
    pub execution_bar_close_time: String,
    pub asset: String,
    pub fill_ids: Vec<String>,
}

pub fn validate_bar_time_audit(
    audit:&Value,context:BarTimeValidationContext<'_>,
)->Result<ResultValidationCheck,ResultValidationError> {
    let rebalance=SliceResultRows(context.rebalance_audit);
    let trades=SliceResultRows(context.rebalance_trades);
    validate_bar_time_audit_sources(audit,BarTimeSourceValidationContext {
        expected_bar_time_contract_id:context.expected_bar_time_contract_id,
        expected_bar_time_contract_hash:context.expected_bar_time_contract_hash,
        expected_stream_graph_hash:context.expected_stream_graph_hash,
        expected_execution_stream_id:context.expected_execution_stream_id,
        expected_decision_stream_id:context.expected_decision_stream_id,
        execution_bars:context.execution_bars,expected_decisions:context.expected_decisions,
        trusted_actions:context.trusted_actions,rebalance_audit:&rebalance,rebalance_trades:&trades,
    },&||false)
}

pub fn validate_bar_time_audit_sources(
    audit:&Value,context:BarTimeSourceValidationContext<'_>,canceled:&dyn Fn()->bool,
)->Result<ResultValidationCheck,ResultValidationError> {
    if canceled() {return Err(audit_error("canceled"));}
    require_text(audit, "schema_version", "bar_time_audit.v1")?;
    require_text(audit, "contract_id", "lo2cin4bt.bar_time_audit.v1")?;
    require_text(
        audit,
        "bar_time_contract_id",
        context.expected_bar_time_contract_id,
    )?;
    require_text(
        audit,
        "bar_time_contract_hash",
        context.expected_bar_time_contract_hash,
    )?;
    require_text(
        audit,
        "stream_graph_hash",
        context.expected_stream_graph_hash,
    )?;
    require_text(
        audit,
        "execution_stream_id",
        context.expected_execution_stream_id,
    )?;
    require_text(
        audit,
        "decision_stream_id",
        context.expected_decision_stream_id,
    )?;
    require_text(
        audit,
        "ordering_contract",
        "available_time,event_time,external_execution_sequence,lifecycle_stage,stream_id,source_sequence",
    )?;
    let mappings = audit
        .get("mappings")
        .and_then(Value::as_array)
        .ok_or_else(|| audit_error("mappings must be an array"))?;
    let terminal_decisions = audit
        .get("terminal_decisions")
        .and_then(Value::as_array)
        .ok_or_else(|| audit_error("terminal_decisions must be an array"))?;
    let mapping_count = usize_field(audit, "mapping_count")?;
    if mapping_count != mappings.len() {
        return Err(audit_error("mapping_count does not match mappings"));
    }
    if usize_field(audit, "external_source_bar_count")? != context.execution_bars.len() {
        return Err(audit_error(
            "external_source_bar_count does not match execution evidence",
        ));
    }
    let expected_mapped_count = context.expected_decisions.iter().filter(|decision|decision.next_execution_index.is_some()).count();
    let expected_terminal_count = context
        .expected_decisions
        .iter()
        .filter(|decision| decision.next_execution_index.is_none())
        .count();
    if mapping_count != expected_mapped_count
        || usize_field(audit, "terminal_decision_count")? != expected_terminal_count
        || terminal_decisions.len() != expected_terminal_count
    {
        return Err(audit_error(
            "mapping/terminal counts do not reconcile with prepared decision evidence",
        ));
    }
    let expected_derived_count =
        if context.expected_decision_stream_id == context.expected_execution_stream_id {
            0
        } else {
            context.expected_decisions.len()
        };
    if usize_field(audit, "derived_decision_bar_count")? != expected_derived_count {
        return Err(audit_error(
            "derived_decision_bar_count does not reconcile with prepared decision evidence",
        ));
    }
    let mut prior_key: Option<&str> = None;
    let mut eligibility_rows_checked = 0usize;
    let mut action_rows_checked = 0usize;
    let mut aggregation_rows_checked = 0usize;
    let execution_lookup = ExecutionBarIndex::new(context.execution_bars)
        .map_err(|error| audit_error(&error.to_string()))?;
    let result_evidence=bar_time_sources::BarTimeResultEvidence::read(context.rebalance_audit,context.rebalance_trades,canceled)?;
    let index=&result_evidence.index;
    for (position,decision) in context.expected_decisions.iter().enumerate() {
        if canceled() {return Err(audit_error("canceled"));}
        let domain=if decision.next_execution_index.is_some() {"expected_decisions"} else {"expected_terminal"};
        if !index.insert(domain,&decision.decision_id,position)? {return Err(audit_error("prepared decision evidence contains duplicate decision IDs"));}
    }
    for (position,action) in context.trusted_actions.iter().enumerate() {
        if canceled() {return Err(audit_error("canceled"));}
        index.insert("expected_actions",&action.action_id,position)?;
        for fill in &action.fill_ids {index.insert("expected_fills",fill,1)?;}
        if action.status=="filled" {index.increment("expected_times",&action.execution_bar_close_time)?;}
    }

    for (row_index, mapping) in mappings.iter().enumerate() {
        if canceled() {return Err(audit_error("canceled"));}
        let decision_id = text_field(mapping, "decision_id")?;
        if !index.insert("seen_decisions",decision_id,1)? {
            return Err(audit_row_error(row_index, "duplicate decision_id"));
        }
        let expected_decision = &context.expected_decisions[index.position("expected_decisions",decision_id)?
            .ok_or_else(||audit_row_error(row_index,"decision_id is not prepared evidence"))?];
        if text_field(mapping, "symbol")? != expected_decision.symbol
            || usize_field(mapping, "decision_index")? != expected_decision.decision_index
            || text_field(mapping, "decision_bar_open_time")?
                != expected_decision.decision_bar_open_time
            || text_field(mapping, "decision_event_time")? != expected_decision.decision_event_time
            || text_field(mapping, "decision_available_time")?
                != expected_decision.decision_available_time
            || usize_field(mapping, "source_count")? != expected_decision.source_count
            || u64_field(mapping, "source_first_external_execution_sequence")?
                != expected_decision.source_first_external_execution_sequence
            || u64_field(mapping, "decision_source_sequence")?
                != expected_decision.decision_source_sequence
            || Some(usize_field(mapping, "execution_index")?)
                != expected_decision.next_execution_index
        {
            return Err(audit_row_error(
                row_index,
                "decision fields do not reconcile with prepared decision evidence",
            ));
        }
        require_text(
            mapping,
            "decision_stream_id",
            context.expected_decision_stream_id,
        )?;
        require_text(
            mapping,
            "execution_stream_id",
            context.expected_execution_stream_id,
        )?;
        require_text(mapping, "lifecycle_stage", "eligible_execution")?;
        let decision_event = text_field(mapping, "decision_event_time")?;
        let decision_available = text_field(mapping, "decision_available_time")?;
        let execution_open = text_field(mapping, "execution_bar_open_time")?;
        let execution_close = text_field(mapping, "execution_bar_close_time")?;
        let execution_available = text_field(mapping, "execution_available_time")?;
        let decision_event_nanos = parse_utc_nanos(decision_event)
            .map_err(|error| audit_row_error(row_index, &error.to_string()))?;
        let decision_available_nanos = parse_utc_nanos(decision_available)
            .map_err(|error| audit_row_error(row_index, &error.to_string()))?;
        let execution_open_nanos = parse_utc_nanos(execution_open)
            .map_err(|error| audit_row_error(row_index, &error.to_string()))?;
        let execution_close_nanos = parse_utc_nanos(execution_close)
            .map_err(|error| audit_row_error(row_index, &error.to_string()))?;
        let execution_available_nanos = parse_utc_nanos(execution_available)
            .map_err(|error| audit_row_error(row_index, &error.to_string()))?;
        if decision_event_nanos > decision_available_nanos
            || decision_available_nanos > execution_open_nanos
            || execution_open_nanos >= execution_close_nanos
            || execution_close_nanos > execution_available_nanos
        {
            return Err(audit_row_error(row_index, "lifecycle ordering is invalid"));
        }
        let decision_source_sequence = u64_field(mapping, "decision_source_sequence")?;
        let execution_sequence = u64_field(mapping, "external_execution_sequence")?;
        if execution_sequence <= decision_source_sequence {
            return Err(audit_row_error(
                row_index,
                "execution sequence is not strictly later than decision source",
            ));
        }
        let execution_index = usize_field(mapping, "execution_index")?;
        let execution = context
            .execution_bars
            .get(execution_index)
            .ok_or_else(|| audit_row_error(row_index, "execution_index is out of bounds"))?;
        if execution.external_execution_sequence != execution_sequence
            || execution.bar_open_timestamp != execution_open
            || execution.event_timestamp != execution_close
            || execution.available_timestamp != execution_available
            || execution.stream_id != context.expected_execution_stream_id
            || (execution.open - f64_field(mapping, "execution_open_price")?).abs() > 1e-12
        {
            return Err(audit_row_error(
                row_index,
                "eligible execution does not reconcile with execution evidence",
            ));
        }
        let expected_index = execution_lookup
            .next_eligible(decision_available, decision_source_sequence)
            .map_err(|error| audit_row_error(row_index, &error.to_string()))?;
        if expected_index != execution_index {
            return Err(audit_row_error(
                row_index,
                "mapping is not the earliest eligible execution",
            ));
        }
        let expected_key = format!(
            "{execution_open}|{execution_open}|{execution_sequence:020}|04:eligible_execution|{}|{decision_source_sequence:020}",
            context.expected_execution_stream_id
        );
        let ordering_key = text_field(mapping, "ordering_key")?;
        if ordering_key != expected_key {
            return Err(audit_row_error(row_index, "ordering_key is not canonical"));
        }
        if prior_key.is_some_and(|prior| ordering_key <= prior) {
            return Err(audit_row_error(
                row_index,
                "ordering_key is duplicate or non-monotonic",
            ));
        }
        prior_key = Some(ordering_key);
        validate_lifecycle_rows(mapping, row_index, ordering_key)?;
        eligibility_rows_checked += 1;

        let lineage = mapping
            .get("aggregation_lineage")
            .and_then(Value::as_array)
            .ok_or_else(|| audit_row_error(row_index, "aggregation_lineage must be an array"))?;
        let expected_lineage = serde_json::to_value(&expected_decision.aggregation_lineage)
            .map_err(|error| audit_row_error(row_index, &error.to_string()))?;
        if mapping.get("aggregation_lineage") != Some(&expected_lineage) {
            return Err(audit_row_error(
                row_index,
                "aggregation lineage does not reconcile with prepared decision evidence",
            ));
        }
        if context.expected_decision_stream_id != context.expected_execution_stream_id
            && lineage.is_empty()
        {
            return Err(audit_row_error(
                row_index,
                "derived decision is missing aggregation lineage",
            ));
        }
        for hop in lineage {
            if text_field(hop, "stream_id")?.is_empty()
                || text_field(hop, "parent_stream_id")?.is_empty()
                || usize_field(hop, "parent_bar_count")? == 0
                || usize_field(hop, "external_source_bar_count")? == 0
                || u64_field(hop, "source_first_external_execution_sequence")?
                    > u64_field(hop, "source_last_external_execution_sequence")?
            {
                return Err(audit_row_error(row_index, "aggregation lineage is invalid"));
            }
            aggregation_rows_checked += 1;
        }

        let action_id = optional_text_field(mapping, "action_id")?;
        let fill_id = optional_text_field(mapping, "eligible_fill_id")?;
        let signal_action = optional_text_field(mapping, "signal_action")?;
        let action_status = optional_text_field(mapping, "action_status")?;
        let action_reason = optional_text_field(mapping, "action_reason")?;
        match (action_id, signal_action, action_status) {
            (None, None, None) if fill_id.is_none() && action_reason.is_none() => {}
            (Some(action_id), Some(signal_action), Some(action_status)) => {
                let trusted = &context.trusted_actions[index.position("expected_actions",action_id)?
                    .ok_or_else(||audit_row_error(row_index,"action_id is orphaned"))?];
                if !index.insert("referenced_actions",action_id,1)? {
                    return Err(audit_row_error(row_index, "duplicate action_id reference"));
                }
                if trusted.action != signal_action
                    || trusted.status != action_status
                    || trusted.execution_bar_close_time != execution_close
                    || trusted.asset != text_field(mapping, "symbol")?
                {
                    return Err(audit_row_error(
                        row_index,
                        "action evidence does not reconcile",
                    ));
                }
                match action_status {
                    "filled" => {
                        let fill_id = fill_id.ok_or_else(|| {
                            audit_row_error(row_index, "filled action is missing eligible_fill_id")
                        })?;
                        if action_reason.is_some()
                            || trusted.fill_ids.len() != 1
                            || trusted.fill_ids[0] != fill_id
                            || !index.insert("referenced_fills",fill_id,1)?
                        {
                            return Err(audit_row_error(
                                row_index,
                                "filled action evidence does not reconcile uniquely",
                            ));
                        }
                        if !result_evidence.has_time(execution_close)?
                            || !result_evidence.reconciles(
                                execution_close,
                                &trusted.asset,
                                signal_action,
                                fill_id,
                            )?
                        {
                            return Err(audit_row_error(
                                row_index,
                                "action/fill does not reconcile with canonical result tables",
                            ));
                        }
                    }
                    "no_op" => {
                        if fill_id.is_some()
                            || action_reason != trusted.reason.as_deref()
                            || action_reason.is_none()
                            || !trusted.fill_ids.is_empty()
                        {
                            return Err(audit_row_error(
                                row_index,
                                "no-op action evidence does not reconcile",
                            ));
                        }
                    }
                    _ => {
                        return Err(audit_row_error(
                            row_index,
                            "action_status must be filled or no_op",
                        ))
                    }
                }
                action_rows_checked += 1;
            }
            _ => {
                return Err(audit_row_error(
                    row_index,
                    "action_id, eligible_fill_id and signal_action must be all present or all null",
                ))
            }
        }
    }
    for (row_index, terminal) in terminal_decisions.iter().enumerate() {
        if canceled() {return Err(audit_error("canceled"));}
        let decision_id = text_field(terminal, "decision_id")?;
        if !index.insert("seen_terminal",decision_id,1)? {
            return Err(audit_row_error(row_index, "duplicate terminal decision_id"));
        }
        let expected = &context.expected_decisions[index.position("expected_terminal",decision_id)?
            .ok_or_else(||audit_row_error(row_index,"terminal decision is not prepared evidence"))?];
        if text_field(terminal, "symbol")? != expected.symbol
            || usize_field(terminal, "decision_index")? != expected.decision_index
            || text_field(terminal, "decision_stream_id")? != context.expected_decision_stream_id
            || text_field(terminal, "decision_bar_open_time")? != expected.decision_bar_open_time
            || text_field(terminal, "decision_event_time")? != expected.decision_event_time
            || text_field(terminal, "decision_available_time")? != expected.decision_available_time
            || usize_field(terminal, "source_count")? != expected.source_count
            || u64_field(terminal, "source_first_external_execution_sequence")?
                != expected.source_first_external_execution_sequence
            || u64_field(terminal, "decision_source_sequence")? != expected.decision_source_sequence
        {
            return Err(audit_row_error(
                row_index,
                "terminal decision does not reconcile with prepared evidence",
            ));
        }
        let signal_action = optional_text_field(terminal, "signal_action")?;
        let status = text_field(terminal, "status")?;
        let reason = optional_text_field(terminal, "reason")?;
        if optional_text_field(terminal, "action_id")?.is_some()
            || optional_text_field(terminal, "eligible_fill_id")?.is_some()
            || terminal.get("execution_index") != Some(&Value::Null)
        {
            return Err(audit_row_error(
                row_index,
                "terminal decision cannot reference execution, action or fill evidence",
            ));
        }
        match expected.expected_signal_action.as_deref() {
            None if signal_action.is_none() && status == "no_signal" && reason.is_none() => {}
            Some(expected_action)
                if signal_action == Some(expected_action)
                    && status == "skipped"
                    && reason == Some("no_eligible_next_execution_bar") => {}
            _ => {
                return Err(audit_row_error(
                    row_index,
                    "terminal signal status/reason does not reconcile",
                ))
            }
        }
        let expected_lineage = serde_json::to_value(&expected.aggregation_lineage)
            .map_err(|error| audit_row_error(row_index, &error.to_string()))?;
        if terminal.get("aggregation_lineage") != Some(&expected_lineage) {
            return Err(audit_row_error(
                row_index,
                "terminal aggregation lineage does not reconcile",
            ));
        }
    }
    if !index.same_keys("seen_terminal","expected_terminal")? {
        return Err(audit_error("prepared terminal decision evidence is orphaned or duplicated"));
    }
    if !index.same_keys("seen_decisions","expected_decisions")? {
        return Err(audit_error("prepared decision evidence is orphaned or not referenced exactly once"));
    }
    if !index.same_keys("referenced_actions","expected_actions")? {
        return Err(audit_error("trusted action evidence is orphaned or not referenced exactly once"));
    }
    if !index.same_keys("referenced_fills","expected_fills")? {
        return Err(audit_error("trusted fill evidence is orphaned or not referenced exactly once"));
    }
    if result_evidence.missing_time {return Err(audit_error("rebalance_audit row is missing Time"));}
    if !index.same_counts("actual_times","expected_times")? {
        return Err(audit_error("rebalance_audit Time rows are not an exact filled-action bijection"));
    }
    if result_evidence.missing_order {return Err(audit_error("rebalance_trades row is missing Order_id"));}
    if !index.same_keys("actual_fills","expected_fills")? || !index.all_one("actual_fills")? {
        return Err(audit_error("rebalance_trades Order_id rows are not an exact fill bijection"));
    }
    Ok(ResultValidationCheck {
        check_id: "bar_time_no_look_ahead".to_string(),
        status: ResultCheckStatus::Passed,
        message: format!(
            "validated {eligibility_rows_checked} ordering/eligibility rows, {aggregation_rows_checked} aggregation lineage rows, {action_rows_checked} reconciled action/fill rows"
        ),
    })
}

fn audit_error(reason: &str) -> ResultValidationError {
    ResultValidationError(format!("bar_time_audit: {reason}"))
}

fn audit_row_error(row: usize, reason: &str) -> ResultValidationError {
    audit_error(&format!("row {row}: {reason}"))
}

fn text_field<'a>(value: &'a Value, field: &str) -> Result<&'a str, ResultValidationError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .ok_or_else(|| audit_error(&format!("{field} must be a non-empty string")))
}

fn optional_text_field<'a>(
    value: &'a Value,
    field: &str,
) -> Result<Option<&'a str>, ResultValidationError> {
    match value.get(field) {
        Some(Value::Null) | None => Ok(None),
        Some(Value::String(text)) if !text.is_empty() => Ok(Some(text)),
        _ => Err(audit_error(&format!(
            "{field} must be null or a non-empty string"
        ))),
    }
}

fn require_text(value: &Value, field: &str, expected: &str) -> Result<(), ResultValidationError> {
    if text_field(value, field)? == expected {
        Ok(())
    } else {
        Err(audit_error(&format!("{field} does not match authority")))
    }
}

fn usize_field(value: &Value, field: &str) -> Result<usize, ResultValidationError> {
    value
        .get(field)
        .and_then(Value::as_u64)
        .and_then(|number| usize::try_from(number).ok())
        .ok_or_else(|| audit_error(&format!("{field} must be a non-negative integer")))
}

fn u64_field(value: &Value, field: &str) -> Result<u64, ResultValidationError> {
    value
        .get(field)
        .and_then(Value::as_u64)
        .ok_or_else(|| audit_error(&format!("{field} must be a non-negative integer")))
}

fn f64_field(value: &Value, field: &str) -> Result<f64, ResultValidationError> {
    value
        .get(field)
        .and_then(Value::as_f64)
        .filter(|number| number.is_finite())
        .ok_or_else(|| audit_error(&format!("{field} must be finite")))
}

#[cfg(test)]
fn table_has_time(rows: &[BTreeMap<String, Value>], expected: &str) -> bool {
    rows.iter()
        .any(|row| row.get("Time").and_then(Value::as_str) == Some(expected))
}

#[cfg(test)]
fn trade_table_reconciles(
    rows: &[BTreeMap<String, Value>],
    expected_time: &str,
    asset: &str,
    signal_action: &str,
    fill_id: &str,
) -> bool {
    rows.iter().any(|row| {
        let action = row.get("Action").and_then(Value::as_str);
        row.get("Time").and_then(Value::as_str) == Some(expected_time)
            && row.get("Asset").and_then(Value::as_str) == Some(asset)
            && row.get("Order_id").and_then(Value::as_str) == Some(fill_id)
            && match signal_action {
                "enter" => matches!(action, Some("buy" | "sell_short")),
                "exit" => matches!(action, Some("exit" | "sell" | "buy_to_cover")),
                _ => false,
            }
    })
}

fn validate_lifecycle_rows(
    mapping: &Value,
    mapping_index: usize,
    eligibility_ordering_key: &str,
) -> Result<(), ResultValidationError> {
    let rows = mapping
        .get("lifecycle")
        .and_then(Value::as_array)
        .ok_or_else(|| audit_row_error(mapping_index, "lifecycle must be an array"))?;
    let action_status = optional_text_field(mapping, "action_status")?;
    let expected_stages: Vec<(&str, usize)> = match action_status {
        None => vec![
            ("decision_event", 0),
            ("decision_available", 1),
            ("eligible_execution", 4),
            ("execution_close", 6),
        ],
        Some("no_op") => vec![
            ("decision_event", 0),
            ("decision_available", 1),
            ("signal", 2),
            ("order", 3),
            ("eligible_execution", 4),
            ("execution_close", 6),
        ],
        Some("filled") => vec![
            ("decision_event", 0),
            ("decision_available", 1),
            ("signal", 2),
            ("order", 3),
            ("eligible_execution", 4),
            ("eligible_fill", 5),
            ("execution_close", 6),
        ],
        Some(_) => {
            return Err(audit_row_error(
                mapping_index,
                "action_status must be filled or no_op",
            ))
        }
    };
    if rows.len() != expected_stages.len() {
        return Err(audit_row_error(
            mapping_index,
            "lifecycle stage count does not match action evidence",
        ));
    }
    let mut previous: Option<(i64, i64, u64, usize, String, u64)> = None;
    let mut eligible_execution_key = None;
    for (row, (expected_stage, rank)) in rows.iter().zip(expected_stages) {
        require_text(row, "lifecycle_stage", expected_stage)?;
        if usize_field(row, "lifecycle_rank")? != rank {
            return Err(audit_row_error(
                mapping_index,
                "lifecycle rank does not match canonical stage order",
            ));
        }
        let available = text_field(row, "available_time")?;
        let event = text_field(row, "event_time")?;
        let sequence = u64_field(row, "external_execution_sequence")?;
        let stream_id = text_field(row, "stream_id")?;
        let source_sequence = u64_field(row, "source_sequence")?;
        let expected_key = format!(
            "{available}|{event}|{sequence:020}|{rank:02}:{expected_stage}|{stream_id}|{source_sequence:020}"
        );
        if text_field(row, "ordering_key")? != expected_key {
            return Err(audit_row_error(
                mapping_index,
                "lifecycle ordering_key is not canonical",
            ));
        }
        if expected_stage == "eligible_execution" {
            eligible_execution_key = Some(text_field(row, "ordering_key")?);
        }
        let tuple = (
            parse_utc_nanos(available)
                .map_err(|error| audit_row_error(mapping_index, &error.to_string()))?,
            parse_utc_nanos(event)
                .map_err(|error| audit_row_error(mapping_index, &error.to_string()))?,
            sequence,
            rank,
            stream_id.to_string(),
            source_sequence,
        );
        if previous.as_ref().is_some_and(|prior| tuple <= *prior) {
            return Err(audit_row_error(
                mapping_index,
                "lifecycle ordering is duplicate or non-monotonic",
            ));
        }
        previous = Some(tuple);
    }
    if eligible_execution_key != Some(eligibility_ordering_key) {
        return Err(audit_row_error(
            mapping_index,
            "mapping ordering_key does not equal eligible_execution lifecycle ordering_key",
        ));
    }
    Ok(())
}

pub fn validate_result_tables(
    view: ResultTableView<'_>,
) -> Result<ResultValidationReport, ResultValidationError> {
    validate_result_tables_with_progress(view, &|_| {})
}

pub struct ResultTableSourceView<'a> {
    pub result_schema_version: &'a str,
    pub equity_curve: &'a dyn ResultRowSource,
    pub execution_equity_curve: &'a dyn ResultRowSource,
    pub holdings: &'a dyn ResultRowSource,
    pub rebalance_audit: &'a dyn ResultRowSource,
    pub rebalance_trades: &'a dyn ResultRowSource,
    pub risk_gate_events: &'a dyn ResultRowSource,
    pub settlements: &'a dyn ResultRowSource,
    pub asset_ledger: Option<crate::trade_ledger::LedgerTableView<'a>>,
}

pub fn validate_result_tables_with_progress(
    view: ResultTableView<'_>, progress: &dyn Fn(usize),
) -> Result<ResultValidationReport, ResultValidationError> {
    let equity_curve = SliceResultRows(view.equity_curve);
    let execution_equity_curve = SliceResultRows(view.execution_equity_curve);
    let holdings = SliceResultRows(view.holdings);
    let rebalance_audit = SliceResultRows(view.rebalance_audit);
    let rebalance_trades = SliceResultRows(view.rebalance_trades);
    let risk_gate_events = SliceResultRows(view.risk_gate_events);
    let settlements = SliceResultRows(view.settlements);
    validate_result_table_sources_with_progress(ResultTableSourceView {
        result_schema_version: view.result_schema_version,
        equity_curve: &equity_curve,
        execution_equity_curve: &execution_equity_curve,
        holdings: &holdings,
        rebalance_audit: &rebalance_audit,
        rebalance_trades: &rebalance_trades,
        risk_gate_events: &risk_gate_events,
        settlements: &settlements,
        asset_ledger: view.asset_ledger,
    }, progress)
}

pub fn validate_result_table_sources_with_progress(
    view: ResultTableSourceView<'_>, progress: &dyn Fn(usize),
) -> Result<ResultValidationReport, ResultValidationError> {
    let sources = view.asset_ledger.map(|ledger|ledger.sources());
    let mut view = view;
    view.asset_ledger = None;
    validate_result_table_sources_with_ledger(view,sources.as_ref().map(|sources|sources.view()),progress)
}

/// Canonical staged ledgers share every check and hash with inline results.
pub fn validate_result_table_sources_with_ledger(
    view: ResultTableSourceView<'_>, ledger_view: Option<crate::trade_ledger::LedgerSourceView<'_>>,
    progress: &dyn Fn(usize),
) -> Result<ResultValidationReport, ResultValidationError> {
    if view.asset_ledger.is_some() {
        return Err(ResultValidationError("ledger source must not shadow a declared inline ledger".into()));
    }
    let mut tables = BTreeMap::from([
        ("equity_curve", view.equity_curve),
        ("holdings", view.holdings),
        ("rebalance_audit", view.rebalance_audit),
        ("rebalance_trades", view.rebalance_trades),
        ("risk_gate_events", view.risk_gate_events),
        ("settlements", view.settlements),
    ]);
    if view.execution_equity_curve.row_count() > 0 {
        tables.insert("execution_equity_curve", view.execution_equity_curve);
    }
    let empty_ledger = SliceResultRows(&[]);
    let ledger_cycles = ledger_view.map(|l|l.cycles).unwrap_or(&empty_ledger);
    let ledger_fills = ledger_view.map(|l|l.fills).unwrap_or(&empty_ledger);
    let ledger_summary = SliceResultRows(ledger_view.map(|l|l.summary).unwrap_or(&[]));
    let ledger_pnl = ledger_view.and_then(|l|l.pnl).unwrap_or(&empty_ledger);
    if let Some(ledger) = ledger_view {
        crate::trade_ledger::validate_ledger_sources(ledger)
            .map_err(|e| ResultValidationError(e.to_string()))?;
        tables.insert("asset_trade_ledger", ledger_cycles);
        tables.insert("asset_fill_ledger", ledger_fills);
        tables.insert("asset_ledger_summary", &ledger_summary);
        if ledger.pnl.is_some() && ledger.summary[0].get("Pnl_contract").is_some_and(|v| !v.is_null()) {
            tables.insert("asset_pnl_ledger", ledger_pnl);
        }
    }
    let mut statistics = BTreeMap::new();
    for (name, rows) in &tables {
        statistics.insert(*name, scan_result_rows(*rows, name)?);
    }
    // Empty execution sources are still subject to completeness/order checks.
    if !statistics.contains_key("execution_equity_curve") {
        statistics.insert("execution_equity_curve", scan_result_rows(view.execution_equity_curve, "execution_equity_curve")?);
    }
    if let Some(ledger) = ledger_view {
        let equity = &statistics["equity_curve"];
        let ledger_end = ledger.summary[0].get("End_equity").and_then(Value::as_f64);
        if equity.last_equity.zip(ledger_end).is_none_or(|(a,b)| (a-b).abs() > 1e-9*a.abs().max(1.0)) {
            return Err(ResultValidationError("ledger final equity mismatch".into()));
        }
        for (column, total) in [("Trade_cost", equity.trade_cost), ("Borrow_cost", equity.borrow_cost)] {
            let total = total.ok_or_else(|| ResultValidationError(format!("ledger requires equity {column}")))?;
            let actual = ledger.summary[0].get(column).and_then(Value::as_f64).unwrap_or(f64::NAN);
            if !actual.is_finite() || (total-actual).abs() > 1e-9*total.abs().max(1.0) {
                return Err(ResultValidationError(format!("ledger {column} does not match equity")));
            }
        }
        if tables.contains_key("asset_pnl_ledger") {
            let curve = if view.execution_equity_curve.row_count() == 0 { view.equity_curve } else { view.execution_equity_curve };
            crate::trade_ledger::reconcile_validated_ledger_nav(ledger, curve.row_count(), |visitor| {
                curve.visit(&mut |row| visitor(row).map_err(|e| ResultValidationError(e.0)))
                    .map_err(|e| crate::trade_ledger::LedgerError(e.0))
            }).map_err(|e| ResultValidationError(e.to_string()))?;
        }
    }
    let table_row_counts = tables.iter().map(|(name, rows)|
        ((*name).to_string(), rows.row_count())).collect::<BTreeMap<_,_>>();
    let mut checks = Vec::new();
    let mut errors = Vec::new();
    if ledger_view.is_some() {
        record_check(
            &mut checks,
            &mut errors,
            "asset_trade_ledger_reconciliation",
            true,
            "asset positions, filled orders, costs and net P&L reconcile".into(),
        );
    }

    record_check(
        &mut checks,
        &mut errors,
        "schema_version",
        view.result_schema_version.starts_with("rust_")
            && view.result_schema_version.ends_with(".v1"),
        format!("result schema is {}", view.result_schema_version),
    );
    record_check(
        &mut checks,
        &mut errors,
        "artifact_completeness",
        view.equity_curve.row_count() > 0,
        "equity_curve is present and non-empty".to_string(),
    );
    record_check(
        &mut checks,
        &mut errors,
        "execution_equity_completeness",
        !view.result_schema_version.starts_with("rust_timeline")
            || view.execution_equity_curve.row_count() > 0,
        "execution_equity_curve is present and non-empty".to_string(),
    );
    record_check(
        &mut checks,
        &mut errors,
        "finite_values",
        tables.keys().all(|name| statistics[name].finite),
        "all numeric result values are finite".to_string(),
    );
    record_check(
        &mut checks,
        &mut errors,
        "event_ordering",
        statistics["equity_curve"].ordered,
        "equity timestamps are monotonic".to_string(),
    );
    record_check(
        &mut checks,
        &mut errors,
        "execution_equity_ordering",
        statistics["execution_equity_curve"].ordered,
        "execution equity timestamps are monotonic".to_string(),
    );
    record_check(
        &mut checks,
        &mut errors,
        "equity_identity",
        statistics["equity_curve"].positive,
        "equity values are positive and finite".to_string(),
    );
    record_check(
        &mut checks,
        &mut errors,
        "execution_equity_identity",
        statistics["execution_equity_curve"].positive,
        "execution equity values are positive and finite".to_string(),
    );
    record_check(
        &mut checks,
        &mut errors,
        "cash_position_reconciliation",
        statistics["equity_curve"].cash_reconciles,
        "cash plus holdings weights reconcile to one when both are available".to_string(),
    );
    record_check(
        &mut checks,
        &mut errors,
        "cost_and_turnover",
        statistics["equity_curve"].costs_valid && statistics["rebalance_audit"].costs_valid,
        "turnover and costs are non-negative".to_string(),
    );
    record_check(
        &mut checks,
        &mut errors,
        "risk_transitions",
        statistics["risk_gate_events"].risk_valid,
        "risk actions use the canonical state-machine vocabulary".to_string(),
    );
    record_check(
        &mut checks,
        &mut errors,
        "settlement_transitions",
        statistics["settlements"].settlement_valid,
        "settlement rows use pending/settled states and non-negative sessions".to_string(),
    );

    let result_hash = hash_row_sources_with_progress(view.result_schema_version, &tables, progress)?;
    if !errors.is_empty() {
        return Err(ResultValidationError(errors.join("; ")));
    }
    Ok(ResultValidationReport {
        schema_version: RESULT_VALIDATION_SCHEMA_VERSION.to_string(),
        status: "valid".to_string(),
        result_schema_version: view.result_schema_version.to_string(),
        result_hash,
        table_row_counts,
        checks,
        errors,
        warnings: Vec::new(),
    })
}

fn record_check(
    checks: &mut Vec<ResultValidationCheck>,
    errors: &mut Vec<String>,
    check_id: &str,
    passed: bool,
    success_message: String,
) {
    let message = if passed {
        success_message
    } else {
        format!("{check_id} check failed")
    };
    checks.push(ResultValidationCheck {
        check_id: check_id.to_string(),
        status: if passed {
            ResultCheckStatus::Passed
        } else {
            ResultCheckStatus::Failed
        },
        message: message.clone(),
    });
    if !passed {
        errors.push(message);
    }
}

fn rows_are_finite(rows: &[BTreeMap<String, Value>]) -> bool {
    rows.iter().all(|row| row.values().all(value_is_finite))
}

fn value_is_finite(value: &Value) -> bool {
    match value {
        Value::Number(number) => number.as_f64().is_some_and(f64::is_finite),
        Value::Array(values) => values.iter().all(value_is_finite),
        Value::Object(values) => values.values().all(value_is_finite),
        _ => true,
    }
}


fn equity_values_are_positive(rows: &[BTreeMap<String, Value>]) -> bool {
    rows.iter().all(|row| {
        numeric_field(row, &["Equity_value", "Equity_after_trade"])
            .is_some_and(|value| value.is_finite() && value >= 0.0)
    })
}

fn holdings_reconcile_with_cash(
    equity_rows: &[BTreeMap<String, Value>],
    _holdings: &[BTreeMap<String, Value>],
) -> bool {
    equity_rows.iter().all(|row| {
        let Some(cash) = numeric_field(row, &["Cash_weight"]) else {
            return true;
        };
        let mut has_weights = false;
        let mut invested = 0.0;
        for (_, value) in row.iter().filter(|(name, _)| name.starts_with("Weight_")) {
            has_weights = true;
            if value.is_null() {
                continue;
            }
            let Some(weight) = value.as_f64() else { return false };
            invested += weight;
        }
        !has_weights || (cash + invested - 1.0).abs() <= 1e-8
    })
}

fn cost_and_turnover_are_valid(
    equity_rows: &[BTreeMap<String, Value>],
    audit_rows: &[BTreeMap<String, Value>],
) -> bool {
    equity_rows.iter().chain(audit_rows.iter()).all(|row| {
        ["Turnover", "Trade_cost", "Cost_drag"]
            .iter()
            .filter_map(|field| numeric_field(row, &[*field]))
            .all(|value| value.is_finite() && value >= -1e-12)
    })
}

fn risk_actions_are_valid(rows: &[BTreeMap<String, Value>]) -> bool {
    rows.iter().all(|row| string_field(row, &["Action"]).is_some_and(|action|
        matches!(action, "flatten" | "permanent_stop" | "shadow_until_recovery"
            | "shadow_recovery_armed" | "shadow_recovery_resumed" | "block_new_orders"
            | "reduce_exposure" | "reduce_selected_positions" | "clamp_order_delta"
            | "margin_liquidation")))
}

fn settlements_are_valid(rows: &[BTreeMap<String, Value>]) -> bool {
    rows.iter().all(|row| {
        let valid_status = string_field(row, &["Status"])
            .is_some_and(|status| matches!(status, "pending" | "settled"));
        let valid_sessions = numeric_field(row, &["Remaining_sessions"])
            .is_some_and(|sessions| sessions >= 0.0 && sessions.fract().abs() <= 1e-12);
        valid_status && valid_sessions
    })
}

fn numeric_field(row: &BTreeMap<String, Value>, names: &[&str]) -> Option<f64> {
    names
        .iter()
        .find_map(|name| row.get(*name).and_then(Value::as_f64))
}

fn string_field<'a>(row: &'a BTreeMap<String, Value>, names: &[&str]) -> Option<&'a str> {
    names
        .iter()
        .find_map(|name| row.get(*name).and_then(Value::as_str))
}

fn hash_row_sources_with_progress(
    result_schema_version: &str,
    tables: &BTreeMap<&str, &dyn ResultRowSource>,
    progress: &dyn Fn(usize),
) -> Result<String, ResultValidationError> {
    use std::io::Write;
    struct HashWriter<'a> {
        digest: Sha256,
        bytes: usize,
        reported: usize,
        progress: &'a dyn Fn(usize),
    }
    impl Write for HashWriter<'_> {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.digest.update(bytes);
            self.bytes += bytes.len();
            if self.bytes - self.reported >= 1024 * 1024 {
                (self.progress)(self.bytes);
                self.reported = self.bytes;
            }
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }
    let mut writer = HashWriter {
        digest: Sha256::new(), bytes: 0, reported: 0, progress,
    };
    {
        let mut buffer = std::io::BufWriter::with_capacity(64 * 1024, &mut writer);
        let io_error = |error: std::io::Error| ResultValidationError(error.to_string());
        buffer.write_all(b"[").map_err(io_error)?;
        serde_json::to_writer(&mut buffer, result_schema_version)
            .map_err(|error| ResultValidationError(error.to_string()))?;
        buffer.write_all(b",{").map_err(io_error)?;
        for (index, (name, rows)) in tables.iter().enumerate() {
            if index != 0 { buffer.write_all(b",").map_err(io_error)?; }
            serde_json::to_writer(&mut buffer, name)
                .map_err(|error| ResultValidationError(error.to_string()))?;
            buffer.write_all(b":[").map_err(io_error)?;
            let mut count = 0;
            rows.visit_hash_rows(&mut |bytes| {
                if count != 0 { buffer.write_all(b",").map_err(io_error)?; }
                buffer.write_all(bytes).map_err(io_error)?;
                count += 1;
                Ok(())
            })?;
            if count != rows.row_count() {
                return Err(ResultValidationError("result row count changed while hashing".into()));
            }
            buffer.write_all(b"]").map_err(io_error)?;
        }
        buffer.write_all(b"}]").map_err(io_error)?;
        buffer.flush().map_err(|error| ResultValidationError(error.to_string()))?;
    }
    if writer.reported != writer.bytes { progress(writer.bytes); }
    Ok(format!("{:x}", writer.digest.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sparse_holdings_still_require_cash_reconciliation() {
        let check = |cash: f64, weight: Value| holdings_reconcile_with_cash(
            &[BTreeMap::from([("Cash_weight".into(), json!(cash)), ("Weight_A".into(), weight)])],
            &[],
        );
        assert!(check(1.0, Value::Null));
        assert!(!check(0.5, Value::Null));
        assert!(!check(1.0, json!("invalid")));
        assert!(check(0.25, json!(0.75)));
    }

    #[test]
    fn result_hash_streams_progress_and_preserves_exact_serialization() {
        let rows = vec![BTreeMap::from([
            ("Unicode".to_string(), json!("交易\\\"\n".repeat(300_000))),
            ("Number".to_string(), json!(1.25)),
        ])];
        let empty: Vec<BTreeMap<String, Value>> = vec![];
        let tables = BTreeMap::from([("a", rows.as_slice()), ("z", empty.as_slice())]);
        let expected_bytes = serde_json::to_vec(&("schema.v1", &tables)).unwrap();
        let observations = std::cell::RefCell::new(Vec::new());
        let actual = hash_tables_with_progress("schema.v1", &tables, &|n| observations.borrow_mut().push(n)).unwrap();
        assert_eq!(actual, format!("{:x}", Sha256::digest(&expected_bytes)));
        let observations = observations.into_inner();
        assert!(observations.len() >= 2, "large results must report incremental work");
        assert_eq!(observations.last(), Some(&expected_bytes.len()));
        assert!(observations.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(observations[0] < expected_bytes.len());
    }

    type BarTimeFixture = (
        Value,
        Vec<SourceBar>,
        Vec<BarTimeTrustedActionEvidence>,
        Vec<BTreeMap<String, Value>>,
        Vec<BTreeMap<String, Value>>,
    );

    fn valid_equity() -> Vec<BTreeMap<String, Value>> {
        vec![BTreeMap::from([
            ("Time".to_string(), json!("2024-01-02")),
            ("Equity_value".to_string(), json!(100.0)),
            ("Cash_weight".to_string(), json!(1.0)),
            ("Turnover".to_string(), json!(0.0)),
        ])]
    }

    fn bar_time_fixture() -> BarTimeFixture {
        let execution = vec![
            SourceBar {
                stream_id: "execution_1m".to_string(),
                external_execution_sequence: 5,
                bar_open_timestamp: "2024-07-03T13:34:00Z".to_string(),
                event_timestamp: "2024-07-03T13:35:00Z".to_string(),
                available_timestamp: "2024-07-03T13:35:00Z".to_string(),
                session_label: "2024-07-03".to_string(),
                open: 104.0,
                high: 105.0,
                low: 103.0,
                close: 104.5,
                volume: 10.0,
            },
            SourceBar {
                stream_id: "execution_1m".to_string(),
                external_execution_sequence: 6,
                bar_open_timestamp: "2024-07-03T13:35:00Z".to_string(),
                event_timestamp: "2024-07-03T13:36:00Z".to_string(),
                available_timestamp: "2024-07-03T13:36:00Z".to_string(),
                session_label: "2024-07-03".to_string(),
                open: 105.0,
                high: 106.0,
                low: 104.0,
                close: 105.5,
                volume: 11.0,
            },
        ];
        let lifecycle = [
            (
                "decision_event",
                0,
                "2024-07-03T13:35:00Z",
                5,
                "decision_5m",
            ),
            (
                "decision_available",
                1,
                "2024-07-03T13:35:00Z",
                5,
                "decision_5m",
            ),
            ("signal", 2, "2024-07-03T13:35:00Z", 5, "decision_5m"),
            ("order", 3, "2024-07-03T13:35:00Z", 5, "decision_5m"),
            (
                "eligible_execution",
                4,
                "2024-07-03T13:35:00Z",
                6,
                "execution_1m",
            ),
            (
                "eligible_fill",
                5,
                "2024-07-03T13:35:00Z",
                6,
                "execution_1m",
            ),
            (
                "execution_close",
                6,
                "2024-07-03T13:36:00Z",
                6,
                "execution_1m",
            ),
        ]
        .into_iter()
        .map(|(stage, rank, timestamp, sequence, stream)| {
            json!({
                "lifecycle_stage": stage,
                "lifecycle_rank": rank,
                "available_time": timestamp,
                "event_time": timestamp,
                "external_execution_sequence": sequence,
                "stream_id": stream,
                "source_sequence": 5,
                "ordering_key": match rank {
                    0 => "2024-07-03T13:35:00Z|2024-07-03T13:35:00Z|00000000000000000005|00:decision_event|decision_5m|00000000000000000005",
                    1 => "2024-07-03T13:35:00Z|2024-07-03T13:35:00Z|00000000000000000005|01:decision_available|decision_5m|00000000000000000005",
                    2 => "2024-07-03T13:35:00Z|2024-07-03T13:35:00Z|00000000000000000005|02:signal|decision_5m|00000000000000000005",
                    3 => "2024-07-03T13:35:00Z|2024-07-03T13:35:00Z|00000000000000000005|03:order|decision_5m|00000000000000000005",
                    4 => "2024-07-03T13:35:00Z|2024-07-03T13:35:00Z|00000000000000000006|04:eligible_execution|execution_1m|00000000000000000005",
                    5 => "2024-07-03T13:35:00Z|2024-07-03T13:35:00Z|00000000000000000006|05:eligible_fill|execution_1m|00000000000000000005",
                    6 => "2024-07-03T13:36:00Z|2024-07-03T13:36:00Z|00000000000000000006|06:execution_close|execution_1m|00000000000000000005",
                    _ => unreachable!(),
                }
            })
        })
        .collect::<Vec<_>>();
        let audit = json!({
            "schema_version": "bar_time_audit.v1",
            "contract_id": "lo2cin4bt.bar_time_audit.v1",
            "bar_time_contract_id": "lo2cin4bt.bar_time_contract.v1",
            "bar_time_contract_hash": "contract-hash",
            "stream_graph_hash": "graph-hash",
            "ordering_contract": "available_time,event_time,external_execution_sequence,lifecycle_stage,stream_id,source_sequence",
            "execution_stream_id": "execution_1m",
            "decision_stream_id": "decision_5m",
            "aggregated": true,
            "external_source_bar_count": 2,
            "derived_decision_bar_count": 2,
            "first_external_available_time": "2024-07-03T13:35:00Z",
            "last_external_available_time": "2024-07-03T13:36:00Z",
            "first_decision_available_time": "2024-07-03T13:35:00Z",
            "last_decision_available_time": "2024-07-03T13:36:00Z",
            "empty_bar_policy": "omit",
            "partial_first_bar_policy": "omit",
            "partial_final_bar_policy": "omit",
            "mapping_count": 1,
            "terminal_decision_count": 1,
            "terminal_decisions": [{
                "symbol": "QQQ",
                "decision_index": 1,
                "decision_id": "QQQ:decision_5m:1",
                "decision_stream_id": "decision_5m",
                "decision_bar_open_time": "2024-07-03T13:35:00Z",
                "decision_event_time": "2024-07-03T13:36:00Z",
                "decision_available_time": "2024-07-03T13:36:00Z",
                "source_count": 1,
                "source_first_external_execution_sequence": 6,
                "decision_source_sequence": 6,
                "aggregation_lineage": [{
                    "stream_id": "decision_5m",
                    "parent_stream_id": "execution_1m",
                    "parent_bar_count": 1,
                    "external_source_bar_count": 1,
                    "source_first_external_execution_sequence": 6,
                    "source_last_external_execution_sequence": 6,
                    "partial": true
                }],
                "signal_action": "enter",
                "status": "skipped",
                "reason": "no_eligible_next_execution_bar",
                "action_id": null,
                "eligible_fill_id": null,
                "execution_index": null
            }],
            "mappings": [{
                "symbol": "QQQ",
                "decision_index": 0,
                "decision_id": "QQQ:decision_5m:0",
                "decision_stream_id": "decision_5m",
                "decision_bar_open_time": "2024-07-03T13:30:00Z",
                "decision_event_time": "2024-07-03T13:35:00Z",
                "decision_available_time": "2024-07-03T13:35:00Z",
                "source_count": 5,
                "source_first_external_execution_sequence": 1,
                "decision_source_sequence": 5,
                "execution_stream_id": "execution_1m",
                "execution_index": 1,
                "execution_bar_open_time": "2024-07-03T13:35:00Z",
                "execution_bar_close_time": "2024-07-03T13:36:00Z",
                "execution_available_time": "2024-07-03T13:36:00Z",
                "external_execution_sequence": 6,
                "execution_open_price": 105.0,
                "lifecycle_stage": "eligible_execution",
                "ordering_key": "2024-07-03T13:35:00Z|2024-07-03T13:35:00Z|00000000000000000006|04:eligible_execution|execution_1m|00000000000000000005",
                "lifecycle": lifecycle,
                "signal_action": "enter",
                "action_id": "action-1",
                "action_status": "filled",
                "action_reason": null,
                "eligible_fill_id": "fill-1",
                "aggregation_lineage": [{
                    "stream_id": "decision_5m",
                    "parent_stream_id": "execution_1m",
                    "parent_bar_count": 5,
                    "external_source_bar_count": 5,
                    "source_first_external_execution_sequence": 1,
                    "source_last_external_execution_sequence": 5,
                    "partial": false
                }]
            }]
        });
        let actions = vec![BarTimeTrustedActionEvidence {
            action_id: "action-1".to_string(),
            action: "enter".to_string(),
            status: "filled".to_string(),
            reason: None,
            execution_bar_close_time: "2024-07-03T13:36:00Z".to_string(),
            asset: "QQQ".to_string(),
            fill_ids: vec!["fill-1".to_string()],
        }];
        let rebalance = vec![BTreeMap::from([(
            "Time".to_string(),
            json!("2024-07-03T13:36:00Z"),
        )])];
        let trades = vec![BTreeMap::from([
            ("Time".to_string(), json!("2024-07-03T13:36:00Z")),
            ("Asset".to_string(), json!("QQQ")),
            ("Action".to_string(), json!("buy")),
            ("Order_id".to_string(), json!("fill-1")),
        ])];
        (audit, execution, actions, rebalance, trades)
    }

    fn fixture_expected_decisions()->Vec<BarTimeExpectedDecisionEvidence> {
        let expected_decisions = vec![
            BarTimeExpectedDecisionEvidence {
                symbol: "QQQ".to_string(),
                decision_index: 0,
                decision_id: "QQQ:decision_5m:0".to_string(),
                decision_bar_open_time: "2024-07-03T13:30:00Z".to_string(),
                decision_event_time: "2024-07-03T13:35:00Z".to_string(),
                decision_available_time: "2024-07-03T13:35:00Z".to_string(),
                source_count: 5,
                source_first_external_execution_sequence: 1,
                decision_source_sequence: 5,
                next_execution_index: Some(1),
                aggregation_lineage: vec![BarTimeExpectedAggregationLineage {
                    stream_id: "decision_5m".to_string(),
                    parent_stream_id: "execution_1m".to_string(),
                    parent_bar_count: 5,
                    external_source_bar_count: 5,
                    source_first_external_execution_sequence: 1,
                    source_last_external_execution_sequence: 5,
                    partial: false,
                }],
                expected_signal_action: Some("enter".to_string()),
            },
            BarTimeExpectedDecisionEvidence {
                symbol: "QQQ".to_string(),
                decision_index: 1,
                decision_id: "QQQ:decision_5m:1".to_string(),
                decision_bar_open_time: "2024-07-03T13:35:00Z".to_string(),
                decision_event_time: "2024-07-03T13:36:00Z".to_string(),
                decision_available_time: "2024-07-03T13:36:00Z".to_string(),
                source_count: 1,
                source_first_external_execution_sequence: 6,
                decision_source_sequence: 6,
                next_execution_index: None,
                aggregation_lineage: vec![BarTimeExpectedAggregationLineage {
                    stream_id: "decision_5m".to_string(),
                    parent_stream_id: "execution_1m".to_string(),
                    parent_bar_count: 1,
                    external_source_bar_count: 1,
                    source_first_external_execution_sequence: 6,
                    source_last_external_execution_sequence: 6,
                    partial: true,
                }],
                expected_signal_action: Some("enter".to_string()),
            },
        ];
        expected_decisions
    }

    fn validate_bar_time_fixture(
        audit: &Value,
        execution: &[SourceBar],
        actions: &[BarTimeTrustedActionEvidence],
        rebalance: &[BTreeMap<String, Value>],
        trades: &[BTreeMap<String, Value>],
    ) -> Result<ResultValidationCheck, ResultValidationError> {
        let expected_decisions=fixture_expected_decisions();
        validate_bar_time_audit(
            audit,
            BarTimeValidationContext {
                expected_bar_time_contract_id: "lo2cin4bt.bar_time_contract.v1",
                expected_bar_time_contract_hash: "contract-hash",
                expected_stream_graph_hash: "graph-hash",
                expected_execution_stream_id: "execution_1m",
                expected_decision_stream_id: "decision_5m",
                execution_bars: execution,
                expected_decisions: &expected_decisions,
                trusted_actions: actions,
                rebalance_audit: rebalance,
                rebalance_trades: trades,
            },
        )
    }

    #[test]
    fn bar_time_source_validation_matches_inline_check_and_rejects_result_tampering() {
        let (audit,execution,actions,rebalance,trades)=bar_time_fixture();
        let directory=tempfile::tempdir().unwrap();
        let mut wrong_time=trades.clone();wrong_time[0].insert("Time".into(),json!("2024-07-03T13:35:00Z"));
        let mut duplicate=trades.clone();duplicate.push(trades[0].clone());
        let mut missing_order=trades.clone();missing_order[0].remove("Order_id");
        for (index,rows) in [trades,wrong_time,duplicate,missing_order].into_iter().enumerate() {
            let mut rebalance_writer=JsonLinesResultWriter::create(directory.path().join(format!("rebalance-{index}.jsonl")),65536).unwrap();
            for row in &rebalance {rebalance_writer.append(row).unwrap();}
            let rebalance_source=rebalance_writer.finish().unwrap();
            let mut trade_writer=JsonLinesResultWriter::create(directory.path().join(format!("trades-{index}.jsonl")),65536).unwrap();
            for row in &rows {trade_writer.append(row).unwrap();}
            let trade_source=trade_writer.finish().unwrap();
            let expected=validate_bar_time_fixture(&audit,&execution,&actions,&rebalance,&rows);
            let decisions=fixture_expected_decisions();
            let actual=validate_bar_time_audit_sources(&audit,BarTimeSourceValidationContext {
                expected_bar_time_contract_id:"lo2cin4bt.bar_time_contract.v1",
                expected_bar_time_contract_hash:"contract-hash",expected_stream_graph_hash:"graph-hash",
                expected_execution_stream_id:"execution_1m",expected_decision_stream_id:"decision_5m",
                execution_bars:&execution,expected_decisions:&decisions,trusted_actions:&actions,
                rebalance_audit:&rebalance_source,rebalance_trades:&trade_source,
            },&||false);
            match (actual,expected) {
                (Ok(actual),Ok(expected))=>assert_eq!(serde_json::to_value(actual).unwrap(),serde_json::to_value(expected).unwrap()),
                (Err(actual),Err(expected))=>assert_eq!(actual,expected),
                _=>panic!("source and inline validation disagree for case {index}"),
            }
        }
    }

    #[test]
    fn bar_time_validator_rejects_hash_order_action_fill_and_result_reconciliation_tampering() {
        let (audit, execution, actions, rebalance, trades) = bar_time_fixture();
        assert_eq!(
            validate_bar_time_fixture(&audit, &execution, &actions, &rebalance, &trades)
                .unwrap()
                .status,
            ResultCheckStatus::Passed
        );

        let mut bad_hash = audit.clone();
        bad_hash["stream_graph_hash"] = json!("tampered");
        assert!(
            validate_bar_time_fixture(&bad_hash, &execution, &actions, &rebalance, &trades)
                .is_err()
        );

        let mut bad_order = audit.clone();
        bad_order["mappings"][0]["lifecycle"][3]["ordering_key"] = json!("tampered");
        assert!(
            validate_bar_time_fixture(&bad_order, &execution, &actions, &rebalance, &trades)
                .is_err()
        );

        let mut bad_action = audit.clone();
        bad_action["mappings"][0]["action_id"] = json!("orphan-action");
        assert!(
            validate_bar_time_fixture(&bad_action, &execution, &actions, &rebalance, &trades)
                .is_err()
        );

        for (field, value) in [
            ("status", json!("no_signal")),
            ("reason", Value::Null),
            ("action_id", json!("fabricated-action")),
            ("eligible_fill_id", json!("fabricated-fill")),
            ("execution_index", json!(1)),
        ] {
            let mut bad_terminal = audit.clone();
            bad_terminal["terminal_decisions"][0][field] = value;
            assert!(
                validate_bar_time_fixture(&bad_terminal, &execution, &actions, &rebalance, &trades)
                    .is_err(),
                "tampered terminal field {field} must fail"
            );
        }

        let mut bad_fill = audit.clone();
        bad_fill["mappings"][0]["eligible_fill_id"] = json!("orphan-fill");
        assert!(
            validate_bar_time_fixture(&bad_fill, &execution, &actions, &rebalance, &trades)
                .is_err()
        );

        let mut bad_trade_order = trades.clone();
        bad_trade_order[0].insert("Order_id".to_string(), json!("other-fill"));
        assert!(validate_bar_time_fixture(
            &audit,
            &execution,
            &actions,
            &rebalance,
            &bad_trade_order
        )
        .is_err());

        let mut duplicate_trade = trades.clone();
        duplicate_trade.push(trades[0].clone());
        assert!(validate_bar_time_fixture(
            &audit,
            &execution,
            &actions,
            &rebalance,
            &duplicate_trade
        )
        .is_err());

        let mut duplicate_rebalance = rebalance.clone();
        duplicate_rebalance.push(rebalance[0].clone());
        assert!(validate_bar_time_fixture(
            &audit,
            &execution,
            &actions,
            &duplicate_rebalance,
            &trades
        )
        .is_err());

        let mut orphan_rebalance = rebalance.clone();
        orphan_rebalance[0].insert("Time".to_string(), json!("2024-07-03T13:37:00Z"));
        assert!(validate_bar_time_fixture(
            &audit,
            &execution,
            &actions,
            &orphan_rebalance,
            &trades
        )
        .is_err());

        let mut extra_trade = trades.clone();
        let mut orphan = trades[0].clone();
        orphan.insert("Order_id".to_string(), json!("orphan-fill"));
        extra_trade.push(orphan);
        assert!(
            validate_bar_time_fixture(&audit, &execution, &actions, &rebalance, &extra_trade)
                .is_err()
        );

        for (field, value) in [
            ("stream_id", json!("other_5m")),
            ("parent_stream_id", json!("other_1m")),
            ("parent_bar_count", json!(4)),
            ("external_source_bar_count", json!(4)),
            ("source_first_external_execution_sequence", json!(2)),
            ("source_last_external_execution_sequence", json!(4)),
        ] {
            let mut bad_lineage = audit.clone();
            bad_lineage["mappings"][0]["aggregation_lineage"][0][field] = value;
            assert!(
                validate_bar_time_fixture(&bad_lineage, &execution, &actions, &rebalance, &trades)
                    .is_err(),
                "tampered lineage field {field} must fail"
            );
        }

        for (field, value) in [
            ("decision_bar_open_time", json!("2024-07-03T13:31:00Z")),
            ("decision_event_time", json!("2024-07-03T13:34:00Z")),
            ("decision_available_time", json!("2024-07-03T13:34:00Z")),
            ("source_count", json!(4)),
            ("source_first_external_execution_sequence", json!(2)),
            ("decision_source_sequence", json!(4)),
        ] {
            let mut bad_decision = audit.clone();
            bad_decision["mappings"][0][field] = value;
            assert!(
                validate_bar_time_fixture(&bad_decision, &execution, &actions, &rebalance, &trades)
                    .is_err(),
                "tampered decision field {field} must fail"
            );
        }

        let mut erased_action = audit.clone();
        erased_action["mappings"][0]["signal_action"] = Value::Null;
        erased_action["mappings"][0]["action_id"] = Value::Null;
        erased_action["mappings"][0]["action_status"] = Value::Null;
        erased_action["mappings"][0]["eligible_fill_id"] = Value::Null;
        assert!(validate_bar_time_fixture(
            &erased_action,
            &execution,
            &actions,
            &rebalance,
            &trades
        )
        .is_err());

        assert!(validate_bar_time_fixture(&audit, &execution, &actions, &rebalance, &[]).is_err());
    }

    #[test]
    fn valid_result_returns_versioned_report_and_hash() {
        let equity = valid_equity();
        let empty = Vec::new();
        let report = validate_result_tables(ResultTableView {
            result_schema_version: "rust_accounting_result_tables.v1",
            equity_curve: &equity,
            execution_equity_curve: &[],
            holdings: &empty,
            rebalance_audit: &empty,
            rebalance_trades: &empty,
            risk_gate_events: &empty,
            settlements: &empty,
            asset_ledger: None,
        })
        .unwrap();

        assert_eq!(report.schema_version, RESULT_VALIDATION_SCHEMA_VERSION);
        assert_eq!(report.status, "valid");
        assert_eq!(report.result_hash.len(), 64);
        assert!(report
            .checks
            .iter()
            .all(|check| check.status == ResultCheckStatus::Passed));
    }

    #[test]
    fn invalid_ordering_and_nan_fail_closed() {
        let equity = vec![
            BTreeMap::from([
                ("Time".to_string(), json!("2024-01-03")),
                ("Equity_value".to_string(), json!(100.0)),
            ]),
            BTreeMap::from([
                ("Time".to_string(), json!("2024-01-02")),
                ("Equity_value".to_string(), json!(-1.0)),
            ]),
        ];
        let empty = Vec::new();
        let error = validate_result_tables(ResultTableView {
            result_schema_version: "rust_accounting_result_tables.v1",
            equity_curve: &equity,
            execution_equity_curve: &[],
            holdings: &empty,
            rebalance_audit: &empty,
            rebalance_trades: &empty,
            risk_gate_events: &empty,
            settlements: &empty,
            asset_ledger: None,
        })
        .unwrap_err();

        assert!(error.0.contains("event_ordering"));
        assert!(error.0.contains("equity_identity"));
    }
}

mod row_sources;
pub use row_sources::{ResultRowSource, SliceResultRows, JsonLinesResultRows, JsonLinesResultWriter};

struct ResultRowStatistics {
    finite: bool, ordered: bool, positive: bool, cash_reconciles: bool,
    costs_valid: bool, risk_valid: bool, settlement_valid: bool,
    last_equity: Option<f64>, trade_cost: Option<f64>, borrow_cost: Option<f64>,
}
fn scan_result_rows(source: &dyn ResultRowSource, table: &str) -> Result<ResultRowStatistics, ResultValidationError> {
    let mut stats = ResultRowStatistics {
        finite:true, ordered:true, positive:true, cash_reconciles:true,
        costs_valid:true, risk_valid:true, settlement_valid:true,
        last_equity:None, trade_cost:Some(0.0), borrow_cost:Some(0.0),
    };
    let mut previous_time: Option<String> = None;
    let mut count = 0;
    source.visit(&mut |row| {
        let one = std::slice::from_ref(row);
        stats.finite &= rows_are_finite(one);
        if matches!(table, "equity_curve" | "execution_equity_curve") {
            let time = string_field(row, &["Time", "Date"]);
            stats.ordered &= time.is_some() && previous_time.as_deref().zip(time).is_none_or(|(a,b)| a<=b);
            previous_time = time.map(str::to_owned);
            stats.positive &= equity_values_are_positive(one);
        }
        if table == "equity_curve" {
            stats.cash_reconciles &= holdings_reconcile_with_cash(one, &[]);
            stats.last_equity = row.get("Equity_value").and_then(Value::as_f64);
            stats.trade_cost = stats.trade_cost.zip(row.get("Trade_cost").and_then(Value::as_f64).filter(|v| v.is_finite())).map(|(a,b)| a+b);
            stats.borrow_cost = stats.borrow_cost.zip(row.get("Borrow_cost").and_then(Value::as_f64).filter(|v| v.is_finite())).map(|(a,b)| a+b);
        }
        if matches!(table, "equity_curve" | "rebalance_audit") {
            stats.costs_valid &= cost_and_turnover_are_valid(one, &[]);
        }
        if table == "risk_gate_events" { stats.risk_valid &= risk_actions_are_valid(one); }
        if table == "settlements" { stats.settlement_valid &= settlements_are_valid(one); }
        count += 1;
        Ok(())
    })?;
    if count != source.row_count() {
        return Err(ResultValidationError("result source row count mismatch".into()));
    }
    Ok(stats)
}

#[cfg(test)]
fn hash_tables_with_progress(schema: &str, tables: &BTreeMap<&str, &[BTreeMap<String,Value>]>, progress: &dyn Fn(usize)) -> Result<String, ResultValidationError> {
    let slices = tables.iter().map(|(name, rows)| (*name, SliceResultRows(rows))).collect::<BTreeMap<_,_>>();
    let sources = slices.iter().map(|(name, rows)| (*name, rows as &dyn ResultRowSource)).collect::<BTreeMap<_,_>>();
    hash_row_sources_with_progress(schema, &sources, progress)
}

fn stock_frozen_reference_price(id:&str,reference:&SourceBar,symbol:&str,
    stock:&BTreeMap<String,crate::market_data_kernel::StockBasisRow>,policy:&Value,
    factors:&crate::market_data_kernel::stock_share_units::FactorIndex,scales:&crate::cash_quantity::ScaleSpec,
)->Result<i64,ResultValidationError> {
    if !stock.is_empty() && stock.get(id).is_none_or(|row|row.symbol!=symbol || row.session_label!=reference.session_label) {
        return Err(ResultValidationError("stock frozen reference instrument/source differs".into()));
    }
    if crate::market_data_kernel::stock_share_units::restores(policy) {
        let original=stock.get(id).ok_or_else(||ResultValidationError("stock frozen restored reference missing".into()))?;
        let factor=factors.factor(symbol,&original.session_label,&original.basis_asof).map_err(cash_validation_error)?;
        crate::market_data_kernel::stock_share_units::price_atoms(original.quote_close,factor,i64::from(scales.price_scale),scales.price_increment).map_err(cash_validation_error)
    } else {validated_cash_source_atoms(reference.close,scales,!stock.is_empty())}
}

fn validated_cash_source_atoms(raw:f64, scales:&crate::cash_quantity::ScaleSpec, stock:bool)->Result<i64,ResultValidationError> {
    if !stock {return crate::perpetual_account_data::decimal_to_atoms(&raw.to_string(),scales.price_scale,true).map_err(cash_validation_error);}
    let factor=10_f64.powi(scales.price_scale as i32);
    let atoms=((raw*factor/scales.price_increment as f64).round() as i64).checked_mul(scales.price_increment).ok_or_else(||ResultValidationError("stock source price overflow".into()))?;
    let bits=format!("{:016x}",raw.to_bits());
    let precision=if (raw as f32 as f64).to_bits()==raw.to_bits(){"binary32_widened_float64"}else{"float64_exact_tick"};
    if ["exact_tick","nearest_tick_within_half_binary32_ulp"].iter().any(|mode|crate::market_data_kernel::cash_v3_price_matches_parent(atoms as i128,&bits,precision,mode,scales.price_scale as i64,scales.price_increment,raw)) {
        return Ok(atoms);
    }
    if let Some(fractional_atoms)=crate::market_data_kernel::exact_fractional_sixtyfourth_atoms(raw,scales.price_scale as i64,scales.price_increment) {
        if crate::market_data_kernel::cash_v3_price_matches_parent(fractional_atoms,&bits,"exact_fractional_sixtyfourth_float64","nearest_tick_round_half_even_from_exact_sixtyfourth",scales.price_scale as i64,scales.price_increment,raw) {
            return i64::try_from(fractional_atoms).map_err(|_|ResultValidationError("stock source price overflow".into()));
        }
    }
    Err(ResultValidationError("stock raw price precision rejected".into()))
}

#[cfg(test)]
mod validated_cash_source_atoms_tests {
    use super::validated_cash_source_atoms;
    use crate::cash_quantity::ScaleSpec;

    fn scale_spec(price_scale: u32) -> ScaleSpec {
        ScaleSpec {
            price_scale,
            price_increment: 1,
            quantity_scale: 6,
            quantity_increment: 1_000_000,
            money_scale: 9,
            money_increment: 1,
        }
    }

    #[test]
    fn stock_validator_accepts_exact_sixtyfourth_ticks_with_round_half_even_and_rejects_bad_prices() {
        let scale3 = scale_spec(3);
        assert_eq!(validated_cash_source_atoms(43.96875, &scale3, true).unwrap(), 43_969);
        assert_eq!(validated_cash_source_atoms(43.9375, &scale3, true).unwrap(), 43_938);
        assert_eq!(validated_cash_source_atoms(44.8125, &scale3, true).unwrap(), 44_812);
        assert_eq!(validated_cash_source_atoms(133.453125, &scale3, true).unwrap(), 133_453);
        assert_eq!(validated_cash_source_atoms(134.015625, &scale3, true).unwrap(), 134_016);

        // Bad / beyond-tolerance prices and coarse cent grid must still be rejected fail-closed.
        assert!(validated_cash_source_atoms(43.9688, &scale3, true).is_err());
        assert!(validated_cash_source_atoms(43.9765625, &scale3, true).is_err());
        assert!(validated_cash_source_atoms(43.96875, &scale_spec(2), true).is_err());
    }
}
