use super::cash_corporate_actions::{build_stock_settlement_schedule,apply_stock_actions};
#[path = "cash_scheduled_actions.rs"]
pub(super) mod scheduled_actions;
#[path = "cash_portfolio_runtime.rs"]
pub(super) mod portfolio;
use super::*;
use crate::unified_target_intent::{DecisionClock, ExecutionAt, ExecutionPhase, IntentBinding, UnifiedTargetIntent};
use crate::cash_execution_matcher::{
    DeterministicExecutionCost, DeterministicFeeModel, DeterministicSlippageModel, EventKey,
    ExactWeight, ExecutionMatcher, ExplicitOrderIntent, MatchingEvent, PriorCompletedCapacity,
    ReferenceQuote, TargetSizingOutcome, TimeInForce,
};
use crate::cash_financial_artifact_writer::{
    append_sink_full_page, write_cash_fill_lineage, write_cash_valuation_series,
    CashArtifactProvenance, CashFillLineageRow, CashFinancialArtifactWriter,
    CashValuationSeriesRow, SinkFullEventRow, WriterConfig,
};
use crate::cash_quantity::cash_event_sink::{
    CanonicalContext, CanonicalEventDigest, CashEventSink, RetentionMode,
};
use crate::cash_quantity::{ReducerConfig, ReducerIdentity, ScaleSpec, Side, ValuationSnapshot};
use crate::market_data_kernel::{
    replay_market_data_bundle_v3_with_consumer, MarketDataBundleV3ReplayBatchConsumer,
    MarketDataBundleV3ReplayInput, TableSpec,
};
use arrow_array::{Array, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray};
use serde_json::{json, Value};
use std::path::Path;

const MAX_CASH_EVIDENCE_ROWS: usize = 32_768;

#[derive(Clone, Debug)]
pub(super) struct CashEvidenceRow {
    pub(super) restored_share_units: bool,
    pub(super) source_row_id: String,
    pub(super) stream_id: String,
    pub(super) symbol: String,
    pub(super) instrument_id: String,
    pub(super) session_label: String,
    pub(super) event_ns: i64,
    pub(super) available_ns: i64,
    pub(super) sequence: u64,
    pub(super) raw_price: i64,
    pub(super) open_price: i64,
    pub(super) close_price: i64,
    evidence_v2: bool,
    pub(super) source_open_bits: Option<u64>,
    pub(super) source_close_bits: Option<u64>,
    pub(super) price_scale: i64,
    pub(super) price_increment: i64,
    pub(super) price_field: String,
    pub(super) raw_price_source: String,
    pub(super) price_basis: String,
    pub(super) corporate_action_status: String,
    pub(super) capacity: i64,
    pub(super) quantity_scale: i64,
    pub(super) quantity_increment: i64,
    pub(super) capacity_completed_ns: i64,
    pub(super) capacity_source_row_id: String,
    pub(super) capacity_source_identity: String,
    pub(super) currency: String,
    pub(super) currency_source_identity: String,
    pub(super) money_scale: i64,
    pub(super) money_increment: i64,
}

#[derive(Clone, Debug)]
struct CashOpenQuoteRow {
    quote_row_id: String,
    execution_source_row_id: String,
    stream_id: String,
    symbol: String,
    instrument_id: String,
    session_label: String,
    event_ns: i64,
    available_ns: i64,
    sequence: u64,
    raw_price: i64,
    price_scale: i64,
    price_increment: i64,
    price_field: String,
    raw_price_source: String,
    price_basis: String,
    corporate_action_status: String,
}

#[derive(Default)]
pub(super) struct CashEvidenceCollector {
    pub(super) rows: Vec<CashEvidenceRow>,
    quotes: Vec<CashOpenQuoteRow>,
    pub(super) target_symbol: String,
    seen_rows: usize,
    seen_quotes: usize,
}

pub(super) struct SharedSingleCashEvidence {
    collector: CashEvidenceCollector,
    stock: BTreeMap<String, crate::market_data_kernel::StockBasisRow>,
}

impl SharedSingleCashEvidence {
    pub(super) fn from_snapshot(
        snapshot: portfolio::PortfolioEvidenceSnapshot<'_>, content_hash: &str, symbol: &str,
    ) -> Result<Self, EngineRuntimeError> {
        let (mut collector, stock) = snapshot.into_single(content_hash, symbol)?;
        collector.rows.sort_by_key(|row| (row.event_ns, row.sequence));
        collector.quotes.sort_by_key(|row| (row.event_ns, row.sequence));
        Ok(Self { collector, stock })
    }
}

impl MarketDataBundleV3ReplayBatchConsumer for CashEvidenceCollector {
    fn consume_validated_batch(
        &mut self,
        spec: &TableSpec,
        batch: &RecordBatch,
    ) -> Result<(), String> {
        match spec.role.as_str() {
            "cash_execution_evidence"
            | "cash_execution_evidence_v2"
            | "cash_execution_evidence_v3" => {
                let evidence_v2 = matches!(
                    spec.role.as_str(),
                    "cash_execution_evidence_v2" | "cash_execution_evidence_v3"
                );
                let evidence_v3 = spec.role == "cash_execution_evidence_v3";
                for row in 0..batch.num_rows() {
                    self.seen_rows = self
                        .seen_rows
                        .checked_add(1)
                        .ok_or("cash evidence row overflow")?;
                    if self.seen_rows > MAX_CASH_EVIDENCE_ROWS {
                        return Err("cash evidence exceeds runtime row bound".into());
                    }
                    let symbol = string(batch, row, "symbol")?;
                    if symbol != self.target_symbol {
                        continue;
                    }
                    let sequence = if evidence_v2 {
                        u64::try_from(self.rows.len())
                            .map_err(|_| "cash execution row ordinal overflow")?
                    } else {
                        let sequence = int(batch, row, "external_execution_sequence")?;
                        u64::try_from(sequence).map_err(|_| "invalid cash execution sequence")?
                    };
                    self.rows.push(CashEvidenceRow {
                        restored_share_units: spec.stock_price_basis_policy.as_ref().is_some_and(crate::market_data_kernel::stock_share_units::restores),
                        source_row_id: string(batch, row, "source_row_id")?,
                        stream_id: string(batch, row, "stream_id")?,
                        symbol,
                        instrument_id: string(batch, row, "instrument_id")?,
                        session_label: string(batch, row, "session_label")?,
                        event_ns: timestamp(batch, row, "event_timestamp")?,
                        available_ns: timestamp(batch, row, "available_timestamp")?,
                        sequence,
                        raw_price: if evidence_v2 {
                            0
                        } else {
                            atom(batch, row, "raw_price_atoms")?
                        },
                        open_price: if evidence_v2 {
                            atom(batch, row, "open_price_atoms")?
                        } else {
                            0
                        },
                        close_price: if evidence_v2 {
                            atom(batch, row, "close_price_atoms")?
                        } else {
                            0
                        },
                        evidence_v2,
                        source_open_bits: if evidence_v3 {
                            Some(parse_source_f64_bits(&string(
                                batch,
                                row,
                                "open_source_f64_bits",
                            )?)?)
                        } else {
                            None
                        },
                        source_close_bits: if evidence_v3 {
                            Some(parse_source_f64_bits(&string(
                                batch,
                                row,
                                "close_source_f64_bits",
                            )?)?)
                        } else {
                            None
                        },
                        price_scale: int(batch, row, "price_scale")?,
                        price_increment: int(batch, row, "price_increment")?,
                        price_field: if evidence_v2 {
                            String::new()
                        } else {
                            string(batch, row, "price_field")?
                        },
                        raw_price_source: string(batch, row, "raw_price_source_identity")?,
                        price_basis: string(batch, row, "price_basis")?,
                        corporate_action_status: string(batch, row, "corporate_action_status")?,
                        capacity: atom(batch, row, "capacity_atoms")?,
                        quantity_scale: int(batch, row, "quantity_scale")?,
                        quantity_increment: int(batch, row, "quantity_increment")?,
                        capacity_completed_ns: timestamp(batch, row, "capacity_completed_at")?,
                        capacity_source_row_id: string(batch, row, "capacity_source_row_id")?,
                        capacity_source_identity: string(batch, row, "capacity_source_identity")?,
                        currency: string(batch, row, "settlement_currency")?,
                        currency_source_identity: string(batch, row, "currency_source_identity")?,
                        money_scale: int(batch, row, "money_scale")?,
                        money_increment: int(batch, row, "money_increment")?,
                    });
                }
            }
            "cash_open_quote_evidence_v1" => {
                for row in 0..batch.num_rows() {
                    self.seen_quotes = self
                        .seen_quotes
                        .checked_add(1)
                        .ok_or("cash open quote row overflow")?;
                    if self.seen_quotes > MAX_CASH_EVIDENCE_ROWS {
                        return Err("cash open quote evidence exceeds runtime row bound".into());
                    }
                    let symbol = string(batch, row, "symbol")?;
                    if symbol != self.target_symbol {
                        continue;
                    }
                    let sequence = int(batch, row, "external_execution_sequence")?;
                    let sequence =
                        u64::try_from(sequence).map_err(|_| "invalid open quote sequence")?;
                    self.quotes.push(CashOpenQuoteRow {
                        quote_row_id: string(batch, row, "quote_row_id")?,
                        execution_source_row_id: string(batch, row, "execution_source_row_id")?,
                        stream_id: string(batch, row, "stream_id")?,
                        symbol,
                        instrument_id: string(batch, row, "instrument_id")?,
                        session_label: string(batch, row, "session_label")?,
                        event_ns: timestamp(batch, row, "quote_event_timestamp")?,
                        available_ns: timestamp(batch, row, "quote_available_timestamp")?,
                        sequence,
                        raw_price: atom(batch, row, "raw_price_atoms")?,
                        price_scale: int(batch, row, "price_scale")?,
                        price_increment: int(batch, row, "price_increment")?,
                        price_field: string(batch, row, "price_field")?,
                        raw_price_source: string(batch, row, "raw_price_source_identity")?,
                        price_basis: string(batch, row, "price_basis")?,
                        corporate_action_status: string(batch, row, "corporate_action_status")?,
                    });
                }
            }
            _ => {}
        }
        Ok(())
    }
}

#[expect(clippy::too_many_arguments, reason = "Keep route, source, timeline and cancellation inputs explicit at the execution boundary")]
pub(super) fn execute_retained_with_callbacks(
    request: &EngineRequestV2, bundle: &RuntimeMarketDataBundle,
    manifest: &MarketDataBundleV3, bundle_root: &str,
    artifact_output_dir: Option<&str>, artifact_run_id: Option<&str>,
    materialization: ResultMaterializationV1,
    canceled: &dyn Fn() -> bool, progress: &dyn Fn(Value),
    captured: Option<portfolio::PortfolioEvidenceSnapshot<'_>>,
    outside_window_next: Option<&OutsideWindowNextBar>,
    shared: Option<&SharedSingleCashEvidence>,
) -> Result<Value, EngineRuntimeError> {
    super::batch_plans::validate_runtime_request_for_bundle(request, bundle)?;
    if request.simulation.cash_quantity_capability.as_ref().is_some_and(|cap|cap["schema_version"]=="cash_quantity_execution.v5") {
        return portfolio::execute_with_callbacks(request,bundle,manifest,bundle_root,artifact_output_dir,artifact_run_id,materialization,canceled,progress,captured);
    }
    if crate::runtime_route::classify_runtime_route(request).is_ok_and(|route| matches!(route, crate::runtime_route::RuntimeRoute::FixedAllocation | crate::runtime_route::RuntimeRoute::DailyRank | crate::runtime_route::RuntimeRoute::CalendarOverlay | crate::runtime_route::RuntimeRoute::ResetTimer | crate::runtime_route::RuntimeRoute::SingleAssetSignal))
        && request.simulation.cash_quantity_capability.as_ref().is_some_and(|cap| cap["schema_version"] == "cash_quantity_execution.v4") {
        return portfolio::execute_with_callbacks(request, bundle, manifest, bundle_root, artifact_output_dir, artifact_run_id, materialization,canceled,progress,None);
    }
    if request.simulation.cash_quantity_capability.as_ref().is_some_and(|c| matches!(c["stock_price_basis_policy"]["schema_version"].as_str(),Some("stock_price_basis_authoring.v1"|"stock_price_basis_authoring.v2"))) {return unsupported("stock_source_binding_required_before_finance");}
    let validation_window = matches!(request.workflow.workflow_id, crate::config::WorkflowId::WalkForwardAnalysis | crate::config::WorkflowId::RollingValidation)
        && matches!(request.workflow.run_scope, crate::engine_request::RunScopeId::ValidationTrainWindow | crate::engine_request::RunScopeId::ValidationTestWindow)
        && request.workflow.window.is_some()
        && materialization == ResultMaterializationV1::Full
        && request.simulation.cash_quantity_capability.as_ref().is_some_and(|c|
            (c["schema_version"] == "cash_quantity_execution.v4" && crate::runtime_route::classify_runtime_route(request).is_ok_and(|route| route == crate::runtime_route::RuntimeRoute::CalendarSameSession))
            || (c["schema_version"] == "cash_quantity_execution.v3" && c["execution_timing"]["mode"] == "next_bar_open_proxy" && crate::runtime_route::is_single_asset_signal_request(request)));
    if request.data_requirements.symbols.len() != 1
        || (request.workflow.run_scope != crate::engine_request::RunScopeId::Single && !validation_window)
        || (request.simulation.cash_quantity_capability.as_ref().is_none_or(|c| c["schema_version"] != "cash_quantity_execution.v4")
            && !crate::runtime_route::is_single_asset_signal_request(request)
            && request
                .strategy
                .decision_plan
                .signals
                .get("position_decision")
                .is_none())
    {
        return unsupported("cash runtime currently supports one single-asset signal candidate");
    }
    let capability = request
        .simulation
        .cash_quantity_capability
        .as_ref()
        .ok_or_else(|| unsupported_value("cash capability is required"))?;
    let account_atoms = request
        .simulation
        .account
        .starting_balance_atoms
        .as_ref()
        .ok_or_else(|| unsupported_value("starting_balance_atoms is required"))?
        .parse::<i64>()
        .map_err(|_| {
            EngineRuntimeError::InvalidRequest(
                "starting_balance_atoms must be an exact integer string".into(),
            )
        })?;
    let quote_runtime = capability.get("schema_version").and_then(Value::as_str)
        == Some("cash_quantity_execution.v2");
    let bar_open_proxy_runtime = capability.get("schema_version").and_then(Value::as_str)
         .is_some_and(|v| matches!(v, "cash_quantity_execution.v3" | "cash_quantity_execution.v4"));
    if bar_open_proxy_runtime
        && manifest
            .tables
            .cash_execution_evidence
            .as_ref()
            .is_none_or(|table| {
                !matches!(
                    table.role.as_str(),
                    "cash_execution_evidence_v2" | "cash_execution_evidence_v3"
                )
            })
    {
        return Err(EngineRuntimeError::InvalidBundle(
            "cash_quantity_execution.v3 requires cash_execution_evidence_v2 or cash_execution_evidence_v3".into(),
        ));
    }
    if quote_runtime && manifest.tables.cash_open_quote_evidence.is_none() {
        return Err(EngineRuntimeError::InvalidBundle(
            "cash_quantity_execution.v2 requires sealed cash_open_quote_evidence".into(),
        ));
    }
    let phase = |operation: &str, state: &str| progress(json!({"stage":"backtester", "phase":"cash_runtime_work", "operation_phase":"cash_runtime_v230", "operation":operation, "state":state}));
    phase("prepare", "started");
    let policy = cash_signal::Policy::parse(request).map_err(EngineRuntimeError::InvalidRequest)?;
    let target = match &policy.exposure {
        Some(weight) => weight.clone(),
        None => ExactWeight { numerator: exact_target_weight(request)?, denominator: 1 },
    };
    let target_enabled = target.numerator != 0;
    let asset = request.data_requirements.symbols[0].clone();
    let (mut owned_collector, owned_stock) = if shared.is_some() {
        (None, None)
    } else if let Some(snapshot) = captured {
        let (collector, stock) = snapshot.into_single(&manifest.seal.content_hash, &asset)?;
        (Some(collector), Some(stock))
    } else {
        let mut collector = CashEvidenceCollector {
            target_symbol: asset.clone(),
            ..Default::default()
        };
        replay_market_data_bundle_v3_with_consumer(
            MarketDataBundleV3ReplayInput {
                manifest: manifest.clone(),
                bundle_root: bundle_root.to_string(),
                batch_rows: 1024,
            },
            &mut collector,
        )
        .map_err(|message| {
            EngineRuntimeError::InvalidBundle(format!("cash evidence replay failed closed: {message}"))
        })?;
        (Some(collector), None)
    };
    if let Some(collector) = owned_collector.as_mut() {
        collector.rows.sort_by_key(|row| (row.event_ns, row.sequence));
        collector.quotes.sort_by_key(|row| (row.event_ns, row.sequence));
    }
    let collector = shared.map(|value| &value.collector)
        .or(owned_collector.as_ref())
        .ok_or_else(|| EngineRuntimeError::InvalidBundle("cash collector missing".into()))?;
    if collector.rows.is_empty() {
        return unsupported(
            "sealed cash_execution_evidence has no row for the requested instrument",
        );
    }
    if quote_runtime {
        validate_v2_capacity_evidence(
            &collector.rows,
            &asset,
            &request.strategy.stream_binding.execution_stream_id,
            capability,
        )?;
        validate_v2_open_quotes(
            &collector.quotes,
            &collector.rows,
            &asset,
            &request.strategy.stream_binding.execution_stream_id,
            capability,
        )?;
    } else if bar_open_proxy_runtime {
        validate_v3_evidence(&collector.rows, &asset, capability, manifest)?;
    } else {
        validate_evidence(&collector.rows, &asset, capability)?;
    }

    let stock_spec = manifest.tables.stock_basis_action_evidence.as_ref();
    if stock_spec.is_some() && capability.get("stock_price_basis_policy").is_none() {
        return unsupported("stock evidence requires explicit stock basis/action policy");
    }
    let captured_stock = shared.map(|value| &value.stock).or(owned_stock.as_ref());
    let loaded_stock = if let Some(spec) = stock_spec.filter(|_| captured_stock.is_none()) {
        Some(crate::market_data_kernel::read_stock_basis_rows(&Path::new(bundle_root).join(&spec.path))
            .map_err(EngineRuntimeError::InvalidBundle)?)
    } else { None };
    let empty_stock = BTreeMap::new();
    let stock_basis_rows = if stock_spec.is_none() { &empty_stock } else {
        captured_stock.or(loaded_stock.as_ref())
            .ok_or_else(|| EngineRuntimeError::InvalidBundle("cash stock evidence missing".into()))?
    };
    let actions_enabled=crate::cash_quantity_contract::corporate_actions_enabled(capability).map_err(|e|EngineRuntimeError::InvalidRequest(e.to_string()))?;
    if actions_enabled {crate::market_data_kernel::require_stock_action_coverage(stock_basis_rows).map_err(EngineRuntimeError::InvalidBundle)?;}
    super::cash_corporate_actions::validate_stock_action_sources(stock_basis_rows,capability)?;
    let stock_action_rows=crate::market_data_kernel::stock_share_units::financial_rows(stock_basis_rows,&capability["stock_price_basis_policy"],&capability_scales(capability)?).map_err(EngineRuntimeError::InvalidBundle)?;
    if crate::market_data_kernel::stock_share_units::restores(&capability["stock_price_basis_policy"])
        && manifest.tables.stock_basis_action_evidence.as_ref().and_then(|spec|spec.stock_price_basis_policy.as_ref())!=Some(&capability["stock_price_basis_policy"]) {
        return unsupported("bound restoration policy differs from sealed producer");
    }
    let stock_settlements = if actions_enabled {build_stock_settlement_schedule(&stock_action_rows, request.simulation.account.dividend_settlement_policy.as_ref())?} else {BTreeMap::new()};
    let prepared = prepare_runtime_streams(request, bundle)?;
    let decision_bars = prepared
        .decision_bars_by_symbol
        .get(&asset)
        .ok_or_else(|| EngineRuntimeError::InvalidBundle("cash decision bars missing".into()))?;
    let execution_bars = prepared
        .execution_bars_by_symbol
        .get(&asset)
        .ok_or_else(|| EngineRuntimeError::InvalidBundle("cash execution bars missing".into()))?;
    let mut stock_execution_bars = execution_bars.clone();
    if !stock_basis_rows.is_empty() {
        let stock_by_session:BTreeMap<_,_> = stock_action_rows.values().filter(|row| row.scope=="execution_parent" && row.symbol==asset).map(|row|(row.session_label.as_str(),row)).collect();
        for bar in &mut stock_execution_bars {
            let row=stock_by_session.get(bar.session_label.as_str()).ok_or_else(|| EngineRuntimeError::InvalidBundle("stock raw execution parent missing".into()))?;
            bar.open=row.quote_open; bar.high=row.quote_high; bar.low=row.quote_low; bar.close=row.quote_close; bar.volume=row.quote_volume;
        }
    }
    let execution_bars = if stock_basis_rows.is_empty() { execution_bars } else { &stock_execution_bars };
    if capability["schema_version"] == "cash_quantity_execution.v4" {
        return scheduled_actions::execute(request, manifest, &collector.rows, execution_bars,
            artifact_output_dir, artifact_run_id, materialization, canceled);
    }
    let projection = super::signal_evaluation_projection(request, &prepared, &asset)?;
    let first_decision_row = projection.decision_start;
    let decision_end = first_decision_row + projection.decision_rows;
    drop(projection);
    let closes = decision_bars
        .iter()
        .map(|bar| bar.close)
        .collect::<Vec<_>>();
    let fields = BTreeMap::from([
        (
            "open".to_string(),
            decision_bars.iter().map(|bar| bar.open).collect(),
        ),
        (
            "high".to_string(),
            decision_bars.iter().map(|bar| bar.high).collect(),
        ),
        (
            "low".to_string(),
            decision_bars.iter().map(|bar| bar.low).collect(),
        ),
        (
            "volume".to_string(),
            decision_bars.iter().map(|bar| bar.volume).collect(),
        ),
    ]);
    let decision_dates = decision_bars.iter().map(|bar| bar.session_label.clone()).collect::<Vec<_>>();
    let dates = crate::computed_fields::DateView::Slice(&decision_dates);
    let mut conditions = None;
    let mut decision_candidate = if policy.stateful {
        let fields = single_signal_fields(request, &closes, &fields, &dates, first_decision_row)?;
        let rules = cash_signal::Conditions::new(request, fields, decision_bars);
        conditions = Some(rules);
        SingleAssetSignalCandidateInput {
            candidate_id: request.strategy.strategy_id.clone(),
            resolved_params: resolved_params(request),
            entry_signal: vec![false; closes.len()],
            exit_signal: vec![false; closes.len()],
            target_weight: target.numerator as f64 / target.denominator as f64,
        }
    } else if request
        .strategy
        .decision_plan
        .signals
        .get("position_decision")
        .is_some()
    {
        let source =
            super::position_decision::prepare_position_target_series_with_dates(
                request, &closes, &fields, &dates, first_decision_row,
            )?;
        // Adapt the shared block evaluator to the existing cash lifecycle. NaN
        // is no action; a known flat target closes only an actual holding.
        SingleAssetSignalCandidateInput {
            candidate_id: source.candidate_id,
            resolved_params: super::resolved_params(request),
            entry_signal: source
                .targets
                .iter()
                .map(|weight| {
                    weight
                        .as_ref()
                        .is_some_and(|w| w.numerator == w.denominator)
                })
                .collect(),
            exit_signal: source
                .targets
                .iter()
                .map(|weight| weight.as_ref().is_some_and(|w| w.numerator == 0))
                .collect(),
            target_weight: 1.0,
        }
    } else {
        super::single_signal_candidate(
            request,
            &closes,
            &fields,
            &dates,
            request.strategy.strategy_id.clone(),
            first_decision_row,
        )?
    };
    super::mask_signal_candidate_to_workflow_window(
        request,
        decision_bars,
        &mut decision_candidate,
    )?;
    if bar_open_proxy_runtime && decision_candidate.entry_signal.iter()
        .zip(&decision_candidate.exit_signal).any(|(entry, exit)| *entry && *exit)
    {
        return unsupported("cash runtime refuses unresolved simultaneous entry and exit signals");
    }
    let scales = capability_scales(capability)?;
    let evidence_lookup = CashEvidenceLookup::new(&collector.rows);
    if conditions.is_some() || policy.exposure.is_some() {
        // Until the first tradable lot the account is flat. A sub-lot target
        // consumes no cash and cannot start a holding clock.
        for i in first_decision_row..decision_end {
            if let Some(rules) = &conditions {
                decision_candidate.entry_signal[i] = rules.flat_entry(i)?;
            }
            if !decision_candidate.entry_signal[i] { continue; }
            let Some(next) = decision_bars[i].next_execution_index else { break };
            let bar = &execution_bars[next - 1];
            let reference = cash_bar_key(bar).and_then(|key| evidence_lookup.rows.get(&key))
                .filter(|rows| rows.len() == 1).map(|rows| rows[0])
                .ok_or_else(|| EngineRuntimeError::InvalidBundle("cash entry requires one completed close".into()))?;
            let quantity = crate::cash_execution_matcher::derive_quantity(
                i128::from(account_atoms) * i128::from(target.numerator),
                i128::from(target.denominator), reference.close_price, &scales,
            ).map_err(|e| EngineRuntimeError::Accounting(format!("cash lot sizing: {e:?}")))?;
            if quantity > 0 { break; }
            decision_candidate.entry_signal[i] = false;
        }
    }
    let has_unexecutable_entry = decision_candidate
        .entry_signal
        .iter()
        .zip(decision_bars)
        .any(|(entry, bar)| *entry && bar.next_execution_index.is_none()
            && !outside_window_next.is_some_and(|proof| proof.matches(&asset, bar)));
    let mut terminal_outside = decision_bars.iter().enumerate().find_map(|(i, bar)| {
        let proof = outside_window_next.filter(|proof| proof.matches(&asset, bar))?;
        if bar.next_execution_index.is_some() { return None; }
        let action = if decision_candidate.entry_signal[i] { "enter" }
            else if decision_candidate.exit_signal[i] { "exit" } else { return None };
        Some(proof.metadata(action))
    });
    let terminal_signals = decision_bars
        .iter()
        .enumerate()
        .filter(|(_, bar)| bar.next_execution_index.is_none()
            && !outside_window_next.is_some_and(|proof| proof.matches(&asset, bar)))
        .map(|(i, bar)| {
            (
                bar.session_label.clone(),
                (
                    decision_candidate.entry_signal[i],
                    decision_candidate.exit_signal[i],
                ),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let candidate = super::remap_signal_candidate_to_execution(
        decision_candidate,
        decision_bars,
        execution_bars.len(),
    )?;
    let first_entry = candidate.entry_signal.iter().position(|value| *value);
    if !target_enabled || first_entry.is_none() {
        if target_enabled && has_unexecutable_entry {
            return Err(EngineRuntimeError::InvalidBundle(
                "entry signal has no strict next execution bar".into(),
            ));
        }
        if materialization == ResultMaterializationV1::SummaryOnly {
            let mut valuation = no_trade_result(
                request,
                manifest,
                capability,
                account_atoms,
                "no_entry_signal",
            );
            if bar_open_proxy_runtime && target_enabled && first_entry.is_none() {
                materialize_no_entry_v3_valuation(
                    &mut valuation,
                    request,
                    manifest,
                    capability,
                    account_atoms,
                    &collector.rows,
                    execution_bars,
                    artifact_output_dir,
                    artifact_run_id,
                    true,
                )?;
            }
            let mut summary = publish_no_trade_summary(
                request,
                manifest,
                capability,
                account_atoms,
                "no_entry_signal",
                artifact_output_dir,
                artifact_run_id,
                None,
                None,
                valuation.get("cash_valuation_result"),
            )?;
            if let Some(evidence) = &terminal_outside { summary["cash_runtime"]["terminal_decision"] = evidence.clone(); }
            return Ok(summary);
        }
        let mut result = no_trade_result(
            request,
            manifest,
            capability,
            account_atoms,
            "no_entry_signal",
        );
        if let Some(evidence) = &terminal_outside { result["cash_runtime"]["terminal_decision"] = evidence.clone(); }
        if bar_open_proxy_runtime && target_enabled && first_entry.is_none() {
            let valuation_rows = materialize_no_entry_v3_valuation(
                &mut result,
                request,
                manifest,
                capability,
                account_atoms,
                &collector.rows,
                execution_bars,
                artifact_output_dir,
                artifact_run_id,
                false,
            )?;
            if materialization == ResultMaterializationV1::Full {
                publish_no_entry_full_performance(
                    &mut result, request, manifest, capability, account_atoms,
                    &collector.rows, execution_bars, stock_basis_rows, bundle_root,
                    artifact_output_dir, artifact_run_id, &valuation_rows,
                )?;
            }
        }
        return Ok(result);
    }
    let entry_index = first_entry.unwrap();
    let destination_index = entry_index.checked_add(1).ok_or_else(|| {
        EngineRuntimeError::InvalidBundle("cash destination execution index overflow".into())
    })?;
    if !bar_open_proxy_runtime
        && candidate
            .exit_signal
            .iter()
            .skip(entry_index)
            .any(|value| *value)
    {
        return unsupported("cash runtime vertical refuses exit or cycle signals");
    }
    let decision = decision_bars
        .iter()
        .find(|bar| bar.next_execution_index == Some(destination_index))
        .ok_or_else(|| {
            EngineRuntimeError::InvalidBundle(
                "entry signal has no strict next execution bar".into(),
            )
        })?;
    let execution = execution_bars.get(destination_index).ok_or_else(|| {
        EngineRuntimeError::InvalidBundle(
            "cash entry execution index is outside the sealed stream".into(),
        )
    })?;
    let submit_ns = parse_utc_nanos(&decision.available_timestamp)
        .map_err(|error| EngineRuntimeError::InvalidBundle(error.to_string()))?;
    let activation_ns = parse_utc_nanos(&execution.bar_open_timestamp)
        .map_err(|error| EngineRuntimeError::InvalidBundle(error.to_string()))?;
    if bar_open_proxy_runtime && submit_ns >= activation_ns {
        return Err(EngineRuntimeError::InvalidBundle(
            "cash v3 submit time must strictly precede destination bar open".into(),
        ));
    }
    let mut destination_evidence_rows = collector.rows.iter().filter(|row| {
        row.session_label == execution.session_label
            && row.stream_id == execution.stream_id
            && row.instrument_id == asset
            && row.symbol == asset
    });
    let evidence = destination_evidence_rows.next().ok_or_else(|| {
        EngineRuntimeError::InvalidBundle(
            "cash execution evidence is missing the signal's activation session".into(),
        )
    })?;
    if destination_evidence_rows.next().is_some() {
        return Err(EngineRuntimeError::InvalidBundle(
            "cash execution evidence has ambiguous rows for the activation session".into(),
        ));
    }
    let capacity_row = collector
        .rows
        .iter()
        .find(|row| row.source_row_id == evidence.capacity_source_row_id)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidBundle(
                "prior capacity source row identity is missing from sealed cash evidence".into(),
            )
        })?;
    let activation_key = EventKey {
        effective_time: activation_ns,
        sequence: execution.external_execution_sequence,
    };
    let destination_quote = if quote_runtime {
        let quote = collector
            .quotes
            .iter()
            .filter(|quote| {
                quote.execution_source_row_id == evidence.source_row_id
                    && quote.stream_id == execution.stream_id
                    && quote.symbol == asset
                    && quote.instrument_id == asset
                    && quote.session_label == execution.session_label
                    && quote.event_ns == activation_ns
                    && quote.available_ns <= activation_ns
                    && (quote.event_ns, quote.sequence)
                        > (activation_key.effective_time, activation_key.sequence)
            })
            .min_by_key(|quote| (quote.event_ns, quote.sequence))
            .ok_or_else(|| {
                EngineRuntimeError::InvalidBundle(
                    "cash v2 destination open quote is missing or not strictly after activation"
                        .into(),
                )
            })?;
        validate_v2_destination_capacity(evidence, capacity_row, quote)?;
        Some(quote)
    } else if bar_open_proxy_runtime {
        validate_v3_destination_evidence(
            evidence,
            capacity_row,
            execution,
            activation_key.clone(),
            capability,
        )
        .map_err(EngineRuntimeError::InvalidBundle)?;
        None
    } else {
        validate_activation_evidence(evidence, capacity_row, activation_key.clone())
            .map_err(EngineRuntimeError::InvalidBundle)?;
        None
    };
    let reference_close_row = if bar_open_proxy_runtime {
        Some(select_v3_reference_close(
            &collector.rows,
            execution_bars,
            &execution.stream_id,
            &asset,
            submit_ns,
            decision.source_execution_sequence,
            activation_ns,
            capability,
        )?)
    } else {
        None
    };
    let reference_quote = if quote_runtime {
        let quote = collector
            .quotes
            .iter()
            .filter(|quote| {
                quote.symbol == asset
                    && quote.instrument_id == asset
                    && quote.stream_id == execution.stream_id
                    && quote.available_ns <= submit_ns
                    && (quote.available_ns, quote.sequence)
                        <= (submit_ns, decision.source_execution_sequence)
            })
            .max_by_key(|quote| (quote.available_ns, quote.sequence))
            .ok_or_else(|| {
                EngineRuntimeError::InvalidBundle(
                    "cash v2 request has no historical open quote available by submit cutoff"
                        .into(),
                )
            })?;
        let parent = collector
            .rows
            .iter()
            .find(|row| row.source_row_id == quote.execution_source_row_id)
            .ok_or_else(|| {
                EngineRuntimeError::InvalidBundle(
                    "cash v2 historical quote parent row is missing".into(),
                )
            })?;
        (
            quote.raw_price,
            quote.available_ns,
            quote.sequence,
            parent.currency.as_str(),
            quote.quote_row_id.as_str(),
            Some(quote),
        )
    } else if let Some(row) = reference_close_row {
        (
            row.close_price,
            row.available_ns,
            row.sequence,
            row.currency.as_str(),
            row.source_row_id.as_str(),
            None,
        )
    } else {
        let row = collector
            .rows
            .iter()
            .filter(|row| {
                row.event_ns <= submit_ns
                    && (row.available_ns, row.sequence)
                        <= (submit_ns, decision.source_execution_sequence)
            })
            .max_by_key(|row| (row.available_ns, row.sequence))
            .ok_or_else(|| {
                EngineRuntimeError::InvalidBundle(
                    "cash request has no request-time-available reference quote".into(),
                )
            })?;
        (
            row.raw_price,
            row.available_ns,
            row.sequence,
            row.currency.as_str(),
            row.source_row_id.as_str(),
            None,
        )
    };
    let (
        reference_price,
        reference_available_ns,
        reference_sequence,
        reference_currency,
        reference_cash_row_id,
        reference_quote_row,
    ) = reference_quote;
    let identity = ReducerIdentity {
        execution_id: request.request_id.clone(),
        candidate_id: request.strategy.strategy_id.clone(),
        account_id: request.request_id.clone(),
        strategy_id: request.strategy.strategy_id.clone(),
        base_currency: reference_currency.to_string(),
        instrument: asset.clone(),
    };
    let cost = capability_cost(capability)?;
    let run_id = artifact_run_id
        .filter(|value| !value.is_empty())
        .unwrap_or(&request.request_id);
    let output = artifact_output_dir
        .ok_or_else(|| unsupported_value("cash execution requires an artifact_output_dir"))?;
    let run_root = Path::new(output)
        .join("cash-runtime-v230")
        .join(safe_component(run_id));
    if let Some(parent) = run_root.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    }
    std::fs::create_dir(&run_root).map_err(|error| {
        EngineRuntimeError::Accounting(format!("cash run output must be new and unique: {error}"))
    })?;
    let (journal, sink) = PrivateCashJournal::open(request, materialization)?;
    let config = ReducerConfig {
        scales: scales.clone(),
        initial_cash: account_atoms,
        identity: identity.clone(),
    };
    let mut matcher = ExecutionMatcher::new_with_cost_and_sink(config, cost.clone(), sink)
        .map_err(|error| {
            EngineRuntimeError::Accounting(format!("cash matcher initialization failed: {error:?}"))
        })?;
    let context = matcher_context(&identity, account_atoms, &scales, &cost);
    phase("prepare", "completed");
    phase("financial_loop", "started");
    let mut execution_first = BTreeMap::new();
    for (index, bar) in execution_bars.iter().enumerate() {
        if let Some(key) = cash_bar_key(bar) { execution_first.entry(key).or_insert(index); }
    }
    let mut valuation_snapshots = Vec::new();
    let mut valuation_series_rows = Vec::new();
    let mut valuation_unavailable_reason = None;
    let mut expected_mark_count = 0u64;
    let mut score_mark_rows = Vec::new();
    let mut score_mark_errors = Vec::new();
    let mut signal_mark_index = None;
    if bar_open_proxy_runtime {
        let window = request.workflow.window.as_ref().ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "cash v3 valuation requires a bounded workflow window".into(),
            )
        })?;
        let required_mark_bars = execution_bars
            .iter()
            .filter(|bar| bar.session_label >= window.start && bar.session_label <= window.end)
            .collect::<Vec<_>>();
        expected_mark_count = u64::try_from(required_mark_bars.len()).map_err(|_| {
            EngineRuntimeError::Accounting("cash valuation mark count overflow".into())
        })?;
        signal_mark_index = required_mark_bars
            .iter()
            .position(|bar| bar.session_label == decision.session_label);
        if signal_mark_index.is_none() {
            valuation_unavailable_reason = Some("signal_session_missing_from_scored_window");
        }
        for (index, bar) in required_mark_bars.iter().enumerate() {
            let row = evidence_lookup.legal_mark(
                bar,
                &evidence.raw_price_source,
                &evidence.currency,
                &evidence.currency_source_identity,
            );
            let next_open_ns = execution_bars
                .iter()
                .find(|next_bar| next_bar.session_label > bar.session_label)
                .and_then(|next_bar| parse_utc_nanos(&next_bar.bar_open_timestamp).ok());
            let timely = row.is_some_and(|row| {
                next_open_ns.is_none_or(|next_open| row.available_ns < next_open)
                    && signal_mark_index.is_none_or(|signal_index| {
                        index >= signal_index || row.available_ns < submit_ns
                    })
            });
            if !timely {
                score_mark_rows.push(None);
                score_mark_errors.push(Some(if row.is_some() {
                    "required_close_available_after_next_session_open"
                } else {
                    "required_mark_source_missing_invalid_or_ambiguous"
                }));
            } else {
                score_mark_rows.push(row);
                score_mark_errors.push(None);
            }
        }
        if let Some(signal_index) = signal_mark_index {
            for index in 0..signal_index {
                if let Some(row) = score_mark_rows[index] {
                    if let Some(reason) = apply_v3_valuation_mark(
                        &mut matcher,
                        &request.request_id,
                        row,
                        &mut valuation_snapshots,
                        &mut valuation_series_rows,
                    )? {
                        valuation_unavailable_reason = Some(reason);
                        break;
                    }
                } else {
                    valuation_unavailable_reason = score_mark_errors[index];
                    break;
                }
            }
        }
    }
    let reference = ReferenceQuote {
        price: reference_price,
        available_at: EventKey {
            effective_time: reference_available_ns,
            sequence: reference_sequence,
        },
        identity: identity.clone(),
    };
    let observed = DecisionClock::Observed {
        source_ns: parse_utc_nanos(&decision.event_timestamp)
            .map_err(|error| EngineRuntimeError::InvalidBundle(error.to_string()))?,
        available_ns: submit_ns,
    };
    let binding = IntentBinding::new(&identity, &scales, observed, ExecutionAt::Open(activation_ns), false);
    let plan = UnifiedTargetIntent {
        phase: ExecutionPhase::Open, schedule: (), weights: target.clone(),
    };
    let order = plan.compile_order(
        &binding, format!("{}::cash-entry", request.request_id),
        EventKey { effective_time: submit_ns, sequence: decision.source_execution_sequence },
        EventKey { effective_time: activation_ns, sequence: execution.external_execution_sequence },
        reference,
    ).map_err(|reason| EngineRuntimeError::Accounting(reason.into()))?;
    let sizing = matcher
        .size_target_weight(order)
        .map_err(|error| {
            EngineRuntimeError::Accounting(format!("cash target sizing failed: {error:?}"))
        })?;
    let (order, sizing_audit) = match sizing {
        TargetSizingOutcome::NotSubmitted { audit } => {
            // No order was submitted, but actual scored valuation events still belong to this execution.
            if bar_open_proxy_runtime && valuation_unavailable_reason.is_none() {
                if let Some(signal_index) = signal_mark_index {
                    for index in signal_index..score_mark_rows.len() {
                        if let Some(row) = score_mark_rows[index] {
                            if let Some(reason) = apply_v3_valuation_mark(
                                &mut matcher,
                                &request.request_id,
                                row,
                                &mut valuation_snapshots,
                                &mut valuation_series_rows,
                            )? {
                                valuation_unavailable_reason = Some(reason);
                                break;
                            }
                        } else {
                            valuation_unavailable_reason = score_mark_errors[index];
                            break;
                        }
                    }
                }
            }
            let snapshot = matcher.snapshot().map_err(|error| {
                EngineRuntimeError::Accounting(format!("cash no-trade snapshot: {error:?}"))
            })?;
            if canceled() { return Err(EngineRuntimeError::Canceled); }
            let reader = journal.reader(&matcher)?;
            drop(matcher);
            let (count, digest, retained) = reader.with_source(|source| publish_financial_artifact(
                &run_root, source, &context, run_id, &identity, manifest, request, materialization,
            ))?;
            let nav_available = valuation_unavailable_reason.is_none()
                && expected_mark_count > 0
                && valuation_series_rows.len() as u64 == expected_mark_count;
            let final_nav = if nav_available {
                valuation_snapshots
                    .last()
                    .map(|row| row["equity_atoms"].clone())
                    .unwrap_or(Value::Null)
            } else {
                Value::Null
            };
            if let RetainedCashArtifact::Summary(artifact) = retained {
                let summary = json!({"schema_version":"cash_summary_result.v1","result_type":"cash_summary",
                    "result_materialization":"summary_only","detail_available":false,"status":"no_trade","reason":"quantity_tick_floor",
                    "candidate_id":identity.candidate_id,"request_id":request.request_id,"request_hash":request.request_hash,
                    "source_bundle_id":manifest.bundle_id,"source_content_hash":manifest.seal.content_hash,
                    "model":{"key":"cash_quantity.v230"},"currency":identity.base_currency,
                    "financial_event_count":count,"financial_digest":digest,"starting_cash_atoms":account_atoms.to_string(),
                    "terminal":{"cash_atoms":snapshot.reducer.cash.to_string(),"position_quantity_atoms":snapshot.reducer.position.quantity.to_string(),
                        "position_basis_atoms":snapshot.reducer.position.gross_basis.to_string(),"realized_pnl_atoms":snapshot.reducer.position.realized.to_string(),
                        "reserved_buy_cash_atoms":snapshot.reserved_buy_cash.to_string(),"reserved_sell_quantity_atoms":snapshot.reserved_sell_quantity.to_string()},
                    "observed_mark_count":valuation_series_rows.len(),"expected_mark_count":expected_mark_count,
                    "final_nav_atoms":final_nav,"valuation_unavailable_reason":valuation_unavailable_reason,
                    "performance_claims":false,"financial_artifact":artifact,
                    "execution_projection":{"available":true,"detail_available":false,"row_count":0,
                        "trade_summary":{"available":true,"completed_count":0,"open_count":0,"winning_count":0,"completed_net_realized_atoms":"0",
                            "net_source":"original_cash_reducer_realized_delta_including_allocated_entry_and_exit_fees.v1"}}});
                std::fs::write(
                    run_root.join("cash_summary_result.v1.json"),
                    serde_json::to_vec_pretty(&summary)
                        .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?,
                )
                .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
                return Ok(json!({"cash_summary_result":summary}));
            }
            let RetainedCashArtifact::Full(artifact) = retained else {
                unreachable!()
            };
            let mut result = no_trade_result(
                request,
                manifest,
                capability,
                account_atoms,
                "quantity_tick_floor",
            );
            result["cash_runtime"]["sizing"] = json!({"equity_atoms":audit.equity,
                "reference_price_atoms":audit.reference_price,"derived_quantity_atoms":audit.derived_quantity});
            result["cash_runtime"]["financial_event_count"] = json!(count);
            result["cash_runtime"]["financial_digest"] = json!(digest);
            result["cash_runtime"]["financial_artifact"] = json!({"schema_version":artifact.schema_version,
                "path":artifact.artifact_path,"sha256":artifact.artifact_file_sha256,
                "manifest_path":artifact.published_root.join("cash_financial_events.v1.manifest.json"),
                "row_count":artifact.row_count,"financial_event_count":artifact.financial_event_count,
                "financial_digest":artifact.financial_digest});
            if bar_open_proxy_runtime {
                let series = write_cash_valuation_series(
                    &run_root,
                    run_id,
                    &identity.candidate_id,
                    &request.request_id,
                    &request.request_hash,
                    &manifest.bundle_id,
                    &manifest.seal.content_hash,
                    "sealed_raw_bar_close_r1",
                    nav_available,
                    expected_mark_count,
                    &valuation_series_rows,
                )
                .map_err(|error| {
                    EngineRuntimeError::Accounting(format!(
                        "cash no-trade valuation publish: {error:?}"
                    ))
                })?;
                let window = request
                    .workflow
                    .window
                    .as_ref()
                    .ok_or_else(|| unsupported_value("cash valuation requires window"))?;
                result["cash_valuation_result"] = json!({"schema_version":"cash_valuation_result.v1","result_type":"cash_valuation",
                    "candidate_id":identity.candidate_id,"request_id":request.request_id,"request_hash":request.request_hash,
                    "source_bundle_id":manifest.bundle_id,"source_content_hash":manifest.seal.content_hash,"currency":identity.base_currency,
                    "valuation_model_id":"sealed_raw_bar_close_r1","nav_status":if nav_available {"available"} else {"unavailable"},
                    "series_complete":nav_available,"expected_mark_count":expected_mark_count.to_string(),
                    "observed_mark_count":valuation_series_rows.len().to_string(),"window_start":window.start,"window_end":window.end,
                    "final_nav_atoms":final_nav,"terminal_position_open":false,"terminal_liquidation":false,
                    "performance_claims":false,"total_return_status":"unavailable","unavailable_reason":valuation_unavailable_reason,
                    "artifacts":{"valuation_series":{"schema_version":series.schema_version,"path":series.path,
                        "manifest_path":series.manifest_path,"sha256":series.artifact_file_sha256,
                        "manifest_sha256":series.manifest_sha256,"row_count":series.row_count.to_string()}}});
            }
            return Ok(result);
        }
        TargetSizingOutcome::Order { intent, audit } => (intent, audit),
    };
    matcher.admit(order).map_err(|error| {
        EngineRuntimeError::Accounting(format!("cash order admission failed closed: {error:?}"))
    })?;
    let execution_quote_key = destination_quote.map(|quote| EventKey {
        effective_time: quote.event_ns,
        sequence: quote.sequence,
    });
    let matching_key = execution_quote_key
        .clone()
        .unwrap_or_else(|| activation_key.clone());
    let matching_price = destination_quote
        .map(|quote| quote.raw_price)
        .unwrap_or_else(|| {
            if bar_open_proxy_runtime {
                evidence.open_price
            } else {
                evidence.raw_price
            }
        });
    let matching_event_id = destination_quote
        .map(|quote| {
            format!(
                "{}::match::cash_open_quote:{}:{}",
                request.request_id,
                quote.quote_row_id.len(),
                quote.quote_row_id
            )
        })
        .unwrap_or_else(|| format!("{}::match::{}", request.request_id, evidence.source_row_id));
    let event = MatchingEvent {
        event_id: matching_event_id.clone(),
        key: matching_key,
        raw_price: matching_price,
        capacity: Some(PriorCompletedCapacity {
            quantity: evidence.capacity,
            completed_at: EventKey {
                effective_time: evidence.capacity_completed_ns,
                sequence: capacity_row.sequence,
            },
            source_id: evidence.capacity_source_row_id.clone(),
            identity: identity.clone(),
        }),
        identity: identity.clone(),
    };
    if bar_open_proxy_runtime && valuation_unavailable_reason.is_none() {
        let signal_index = signal_mark_index.expect("validated signal mark index");
        if let Some(row) = score_mark_rows[signal_index] {
            if let Some(reason) = apply_v3_valuation_mark(
                &mut matcher,
                &request.request_id,
                row,
                &mut valuation_snapshots,
                &mut valuation_series_rows,
            )? {
                valuation_unavailable_reason = Some(reason);
            }
        } else {
            valuation_unavailable_reason = score_mark_errors[signal_index];
        }
    }
    let mut applied_stock_actions = std::collections::BTreeSet::new();
    let mut reinvestments = super::cash_reinvestment::Reinvestments::new(request.simulation.account.dividend_reinvestment_policy.as_ref()).map_err(EngineRuntimeError::InvalidRequest)?;
    reinvestments.register(apply_stock_actions(&mut matcher, &stock_action_rows, &stock_settlements, &mut applied_stock_actions, evidence, execution_bars, capability, request.simulation.account.dividend_settlement_policy.as_ref())?).map_err(EngineRuntimeError::Accounting)?;
    let activation_result = if bar_open_proxy_runtime {
        matcher.activate_next_bar_open_proxy(event)
    } else {
        matcher.activate(event)
    };
    let activation = activation_result.map_err(|error| {
        EngineRuntimeError::Accounting(format!("cash matcher activation failed closed: {error:?}"))
    })?;
    if activation.fills.len() != 1 {
        return unsupported("cash runtime expected one admitted initial fill");
    }
    let mut holding = cash_signal::Holding::filled(destination_index);
    let mut lineage_rows = vec![CashFillLineageRow { target_timing: None,
        fill_id: format!(
            "{}::fill::{}::0",
            matching_event_id, activation.fills[0].order_id
        ),
        execution_source_row_id: evidence.source_row_id.clone(),
        destination_row_id: evidence.source_row_id.clone(),
        prior_capacity_source_row_id: evidence.capacity_source_row_id.clone(),
        prior_capacity_source_identity: evidence.capacity_source_identity.clone(),
    }];
    if bar_open_proxy_runtime {
        if valuation_unavailable_reason.is_none() {
            let signal_index = signal_mark_index.expect("validated signal mark index");
            for index in signal_index + 1..score_mark_rows.len() {
                if let Some(row) = score_mark_rows[index] {
                    let execution_index = execution_first
                        .get(&cash_row_key(row)).copied()
                        .ok_or_else(|| {
                            EngineRuntimeError::InvalidBundle(
                                "cash score row has no execution bar".into(),
                            )
                        })?;
                    reinvestments.register(apply_stock_actions(&mut matcher, &stock_action_rows, &stock_settlements, &mut applied_stock_actions, row, execution_bars, capability, request.simulation.account.dividend_settlement_policy.as_ref())?).map_err(EngineRuntimeError::Accounting)?;
                    let held = matcher
                        .snapshot()
                        .map_err(|error| {
                            EngineRuntimeError::Accounting(format!("cash snapshot: {error:?}"))
                        })?
                        .reducer
                        .position
                        .quantity;
                    let next_index = execution_index + 1;
                    let bar = &execution_bars[execution_index];
                    let mut terminal_exit = false;
                    let (enter, exit) = if let Some(rules) = &conditions {
                        let fire = rules.transition(&policy, &mut holding, held > 0,
                            execution_index, bar.external_execution_sequence)?;
                        (fire && held == 0, fire && held > 0)
                    } else {
                        let (last_entry, last_exit) = terminal_signals.get(&row.session_label)
                            .copied().unwrap_or_default();
                        let eligible = held > 0 && holding.eligible(&policy, execution_index);
                        terminal_exit = eligible && last_exit;
                        (held == 0 && (last_entry || candidate.entry_signal[execution_index]),
                         eligible && (last_exit || candidate.exit_signal[execution_index]))
                    };
                    let transition = if exit || enter {
                        // Timer expiry consumes the current daily close, even
                        // between two weekly observations.
                        let daily;
                        let source = if conditions.is_some() {
                            daily = direct_prepared_decision(bar.as_view(), execution_bars.get(next_index).map(|_| next_index));
                            &daily
                        } else {
                            let mut decisions = decision_bars.iter().filter(|b| b.next_execution_index == Some(next_index)
                                || b.next_execution_index.is_none() && b.session_label == row.session_label);
                            decisions.next().filter(|_| decisions.next().is_none()).ok_or_else(||
                                EngineRuntimeError::InvalidBundle("cash cycle requires one unambiguous decision for the next open".into()))?
                        };
                        if source.next_execution_index.is_none() {
                            let action = if exit { "exit" } else { "enter" };
                            let proof = outside_window_next.filter(|proof| proof.matches(&asset, source))
                                .ok_or_else(|| EngineRuntimeError::InvalidBundle(format!(
                                    "{} signal has no strict next execution bar", if exit { "exit" } else { "entry" })))?;
                            terminal_outside = Some(proof.metadata(action));
                            None
                        } else {
                            admit_v3_transition(
                                &mut matcher, request, capability, &identity, &scales,
                                &collector.rows, execution_bars, source, next_index, held, &target,
                            )?
                        }
                    } else {
                        None
                    };
                    if let Some(reason) = apply_v3_valuation_mark(
                        &mut matcher,
                        &request.request_id,
                        row,
                        &mut valuation_snapshots,
                        &mut valuation_series_rows,
                    )? {
                        valuation_unavailable_reason = Some(reason);
                        break;
                    }
                    let mut drip_transition = None;
                    for symbol in reinvestments.ordered_symbols() {
                        let next_bar=execution_bars.get(execution_index+1).filter(|bar|request.workflow.window.as_ref().is_some_and(|window|bar.session_label<=window.end));
                        let next_row=next_bar.and_then(|bar|collector.rows.iter().find(|evidence|cash_row_matches_source_bar(evidence,bar)));
                        let next_open=next_bar.map(|bar|parse_utc_nanos(&bar.bar_open_timestamp)).transpose().map_err(|error|EngineRuntimeError::InvalidBundle(error.to_string()))?;
                        let positive=held>0 && !exit && !terminal_exit;
                        if reinvestments.decide(&symbol,&mut matcher,positive,row,next_open,&identity).map_err(EngineRuntimeError::Accounting)? {
                            let destination=next_row.ok_or_else(||EngineRuntimeError::InvalidBundle("reinvestment destination missing".into()))?;
                            let event=MatchingEvent{event_id:format!("{}::reinvestment-open::{}",request.request_id,destination.source_row_id),key:EventKey{effective_time:next_open.unwrap(),sequence:destination.sequence},raw_price:destination.open_price,
                                capacity:Some(PriorCompletedCapacity{quantity:destination.capacity,completed_at:EventKey{effective_time:destination.capacity_completed_ns,sequence:row.sequence},source_id:destination.capacity_source_row_id.clone(),identity:identity.clone()}),identity:identity.clone()};
                            drip_transition=Some((event,destination));
                        }
                    }
                    let transition=transition.or(drip_transition);
                    if let Some((event, destination)) = transition {
                        reinvestments.register(apply_stock_actions(&mut matcher, &stock_action_rows, &stock_settlements, &mut applied_stock_actions, destination, execution_bars, capability, request.simulation.account.dividend_settlement_policy.as_ref())?).map_err(EngineRuntimeError::Accounting)?;
                        let event_id = event.event_id.clone();
                        let outcome =
                            matcher
                                .activate_next_bar_open_proxy(event)
                                .map_err(|error| {
                                    EngineRuntimeError::Accounting(format!(
                                        "cash cycle activation: {error:?}"
                                    ))
                                })?;
                        reinvestments.record_fills(&outcome,&scales,&cost).map_err(EngineRuntimeError::Accounting)?;
                        if enter && !outcome.fills.is_empty() {
                            holding = cash_signal::Holding::filled(next_index);
                        }
                        for (fill_index, fill) in outcome.fills.iter().enumerate() {
                            lineage_rows.push(CashFillLineageRow { target_timing: None,
                                fill_id: format!(
                                    "{}::fill::{}::{}",
                                    event_id, fill.order_id, fill_index
                                ),
                                execution_source_row_id: destination.source_row_id.clone(),
                                destination_row_id: destination.source_row_id.clone(),
                                prior_capacity_source_row_id: destination
                                    .capacity_source_row_id
                                    .clone(),
                                prior_capacity_source_identity: destination
                                    .capacity_source_identity
                                    .clone(),
                            });
                        }
                    }
                } else {
                    valuation_unavailable_reason = score_mark_errors[index];
                    break;
                }
            }
        }
        if (valuation_snapshots.is_empty()
            || valuation_snapshots.len() as u64 != expected_mark_count)
            && valuation_unavailable_reason.is_none()
        {
            valuation_unavailable_reason = Some("required_mark_unavailable");
        }
    }
    let snapshot = matcher.snapshot().map_err(|error| {
        EngineRuntimeError::Accounting(format!("cash matcher snapshot failed: {error:?}"))
    })?;
    if !bar_open_proxy_runtime && snapshot.reducer.position.quantity <= 0 {
        return unsupported(
            "cash runtime vertical expected one admitted fill and positive position",
        );
    }
    let applied_fill = &activation.fills[0];
    let canceled_quantity = activation
        .cancellations
        .iter()
        .filter(|cancellation| cancellation.order_id == applied_fill.order_id)
        .try_fold(0i64, |total, cancellation| {
            total.checked_add(cancellation.quantity)
        })
        .ok_or_else(|| EngineRuntimeError::Accounting("cash canceled quantity overflow".into()))?;
    let remaining_quantity = sizing_audit
        .derived_quantity
        .checked_sub(applied_fill.quantity)
        .and_then(|remaining| remaining.checked_sub(canceled_quantity))
        .ok_or_else(|| {
            EngineRuntimeError::Accounting(
                "cash accepted, filled, and canceled quantities do not reconcile".into(),
            )
        })?;
    phase("financial_loop", "completed");
    phase("artifact_writes", "started");
    if canceled() { return Err(EngineRuntimeError::Canceled); }
    let reader = journal.reader(&matcher)?;
    drop(matcher);
    let (financial_count, financial_digest, artifact) = reader.with_source(|source| publish_financial_artifact(
        &run_root, source, &context, run_id, &identity, manifest, request, materialization,
    ))?;
    let financial_hash = match &artifact {
        RetainedCashArtifact::Full(artifact) => Some(artifact.artifact_file_sha256.as_str()),
        _ => None,
    };
    let execution_projection = reader.with_source(|source| {
        let source = source.open().map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
        crate::cash_financial_artifact_writer::write_cash_execution_projection(
            &source,
            &run_root.join("published"),
            run_id,
            &identity.candidate_id,
            &manifest.seal.content_hash,
            &financial_digest,
            financial_hash,
            materialization == ResultMaterializationV1::SummaryOnly,
        )
        .map_err(|error| {
            EngineRuntimeError::Accounting(format!("cash display projection: {error:?}"))
        })
    })?;
    let artifact = match artifact {
        RetainedCashArtifact::Full(artifact) => artifact,
        RetainedCashArtifact::Summary(artifact) => {
            // Actual terminal state and verified event digest; no curve/fill/ledger fabrication.
            let summary = json!({"schema_version":"cash_summary_result.v1","result_type":"cash_summary",
                "result_materialization":"summary_only","detail_available":false,
                "candidate_id":identity.candidate_id,"request_id":request.request_id,"request_hash":request.request_hash,
                "source_bundle_id":manifest.bundle_id,"source_content_hash":manifest.seal.content_hash,
                "model":{"key":"cash_quantity.v230"},"currency":identity.base_currency,
                "financial_event_count":financial_count,"financial_digest":financial_digest,
                "terminal":{"cash_atoms":snapshot.reducer.cash.to_string(),
                    "position_quantity_atoms":snapshot.reducer.position.quantity.to_string(),
                    "position_basis_atoms":snapshot.reducer.position.gross_basis.to_string(),
                    "realized_pnl_atoms":snapshot.reducer.position.realized.to_string(),
                    "reserved_buy_cash_atoms":snapshot.reserved_buy_cash.to_string(),
                    "reserved_sell_quantity_atoms":snapshot.reserved_sell_quantity.to_string()},
                "starting_cash_atoms":account_atoms.to_string(),
                "observed_mark_count":valuation_series_rows.len(),"expected_mark_count":expected_mark_count,
                "final_nav_atoms":valuation_snapshots.last().map(|row|row["equity_atoms"].clone()),
                "performance_claims":false,"financial_artifact":artifact,"execution_projection":execution_projection});
            let output = run_root.join("cash_summary_result.v1.json");
            std::fs::write(
                &output,
                serde_json::to_vec_pretty(&summary)
                    .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?,
            )
            .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
            return Ok(json!({"cash_summary_result":summary}));
        }
    };
    let valuation_artifact = if bar_open_proxy_runtime {
        Some(
            write_cash_valuation_series(
                &run_root,
                run_id,
                &identity.candidate_id,
                &request.request_id,
                &request.request_hash,
                &manifest.bundle_id,
                &manifest.seal.content_hash,
                "sealed_raw_bar_close_r1",
                valuation_unavailable_reason.is_none()
                    && !valuation_snapshots.is_empty()
                    && valuation_snapshots.len() as u64 == expected_mark_count,
                expected_mark_count,
                &valuation_series_rows,
            )
            .map_err(|error| {
                EngineRuntimeError::Accounting(format!(
                    "cash valuation series publish failed: {error:?}"
                ))
            })?,
        )
    } else {
        None
    };
    let fill_lineage = if bar_open_proxy_runtime {
        Some(
            write_cash_fill_lineage(
                &artifact.published_root,
                run_id,
                &identity.candidate_id,
                &manifest.seal.content_hash,
                &artifact.artifact_file_sha256,
                &lineage_rows,
            )
            .map_err(|error| {
                EngineRuntimeError::Accounting(format!("cash fill lineage publish: {error:?}"))
            })?,
        )
    } else {
        None
    };
    let mut source_result = json!({
        "cash_execution_evidence_row_id":evidence.source_row_id,
        "raw_price_source_identity":evidence.raw_price_source,
        "capacity_source_row_id":evidence.capacity_source_row_id,
        "capacity_source_identity":evidence.capacity_source_identity,
        "currency_source_identity":evidence.currency_source_identity,
        "settlement_currency":evidence.currency,
        "price_scale":evidence.price_scale,
        "price_increment":evidence.price_increment,
        "quantity_scale":evidence.quantity_scale,
        "quantity_increment":evidence.quantity_increment,
        "money_scale":evidence.money_scale,
        "money_increment":evidence.money_increment
    });
    let mut timing_result = json!({
        "decision_session_label":decision.session_label,
        "decision_event_timestamp":decision.event_timestamp,
        "decision_available_timestamp":decision.available_timestamp,
        "decision_source_execution_sequence":decision.source_execution_sequence,
        "submit_cutoff_timestamp":decision.available_timestamp,
        "signal_slot_index":entry_index,
        "destination_execution_index":destination_index,
        "destination_session_label":execution.session_label,
        "destination_bar_open_timestamp":execution.bar_open_timestamp,
        "destination_external_execution_sequence":execution.external_execution_sequence,
        "reference_quote_source_row_id":reference_cash_row_id,
        "reference_quote_available_ns":reference_available_ns,
        "reference_quote_external_execution_sequence":reference_sequence
    });
    if bar_open_proxy_runtime {
        source_result["execution_bar_row_id"] = json!(evidence.source_row_id);
        source_result["destination_open_row_id"] = json!(evidence.source_row_id);
        source_result["destination_open_price_atoms"] = json!(evidence.open_price.to_string());
        timing_result["reference_close_event_ns"] = json!(reference_close_row
            .map(|row| row.event_ns)
            .unwrap_or_default());
        timing_result["reference_close_available_ns"] = json!(reference_available_ns);
        timing_result["reference_close_external_execution_sequence"] = json!(reference_sequence);
    }
    if let Some(reference) = reference_close_row {
        source_result["reference_close_row_id"] = json!(reference.source_row_id);
        source_result["reference_close_price_atoms"] = json!(reference.close_price.to_string());
        source_result["reference_close_source_identity"] = json!(reference.raw_price_source);
    }
    if let Some(quote) = destination_quote {
        source_result["cash_open_quote_row_id"] = json!(quote.quote_row_id);
        source_result["cash_open_quote_execution_source_row_id"] =
            json!(quote.execution_source_row_id);
        source_result["cash_open_quote_stream_id"] = json!(quote.stream_id);
        source_result["cash_open_quote_symbol"] = json!(quote.symbol);
        source_result["cash_open_quote_instrument_id"] = json!(quote.instrument_id);
        source_result["cash_open_quote_session_label"] = json!(quote.session_label);
        source_result["cash_open_quote_raw_price_atoms"] = json!(quote.raw_price.to_string());
        source_result["cash_open_quote_raw_price_source_identity"] = json!(quote.raw_price_source);
        source_result["cash_open_quote_price_scale"] = json!(quote.price_scale);
        source_result["cash_open_quote_price_increment"] = json!(quote.price_increment);
        source_result["cash_open_quote_price_field"] = json!(quote.price_field);
        source_result["cash_open_quote_price_basis"] = json!(quote.price_basis);
        source_result["cash_open_quote_corporate_action_status"] =
            json!(quote.corporate_action_status);
        timing_result["cash_open_quote_event_ns"] = json!(quote.event_ns);
        timing_result["cash_open_quote_available_ns"] = json!(quote.available_ns);
        timing_result["cash_open_quote_external_execution_sequence"] = json!(quote.sequence);
        if let Some(reference) = reference_quote_row {
            timing_result["cash_open_quote_reference_row_id"] = json!(reference.quote_row_id);
            timing_result["cash_open_quote_reference_event_ns"] = json!(reference.event_ns);
            timing_result["cash_open_quote_reference_available_ns"] = json!(reference.available_ns);
            timing_result["cash_open_quote_reference_external_execution_sequence"] =
                json!(reference.sequence);
            timing_result["cash_open_quote_reference_raw_price_atoms"] =
                json!(reference.raw_price.to_string());
            timing_result["cash_open_quote_reference_raw_price_source_identity"] =
                json!(reference.raw_price_source);
            timing_result["cash_open_quote_reference_price_scale"] = json!(reference.price_scale);
            timing_result["cash_open_quote_reference_price_increment"] =
                json!(reference.price_increment);
            source_result["cash_execution_evidence_raw_price_source_identity"] =
                json!(evidence.raw_price_source);
            source_result["raw_price_source_identity"] = json!(quote.raw_price_source);
        }
    }
    let mut runtime_result = json!({
        "model":{"key":"cash_quantity.v230"},"status":"filled","request_hash":request.request_hash,"source_bundle_id":manifest.bundle_id,"source_content_hash":manifest.seal.content_hash,
        "source":source_result,
        "timing":timing_result,
        "sizing":{"equity_atoms":sizing_audit.equity,"reference_price_atoms":sizing_audit.reference_price,"derived_quantity_atoms":sizing_audit.derived_quantity},
        "order":{"accepted_quantity":sizing_audit.derived_quantity,"filled_quantity":applied_fill.quantity,"canceled_quantity":canceled_quantity,"remaining_quantity":remaining_quantity,"fill_price_atoms":applied_fill.price,"cash_atoms":snapshot.reducer.cash,"basis_atoms":snapshot.reducer.position.gross_basis},
        "financial_event_count":financial_count,"financial_digest":financial_digest,"artifact_file_sha256":artifact.artifact_file_sha256,"artifact_path":artifact.artifact_path,"artifact_identity":{"run_id":artifact.run_id,"candidate_id":artifact.candidate_id,"row_count":artifact.row_count,"bundle_id":manifest.bundle_id}
    });
    runtime_result["execution_projection"] = execution_projection.clone();
    if let Some(weight) = &policy.exposure {
        runtime_result["sizing"]["target_exposure"] =
            json!({"numerator":weight.numerator,"denominator":weight.denominator});
    }
    if bar_open_proxy_runtime {
        let valuation_status = if valuation_unavailable_reason.is_some() {
            "unavailable"
        } else {
            "available"
        };
        runtime_result["valuation"] = json!({
            "status":valuation_status,
            "model":"sealed_raw_bar_close_r1",
            "snapshots":valuation_snapshots,
            "open_position":snapshot.reducer.position.quantity > 0,
            "terminal_liquidation":false,
            "unavailable_reason":valuation_unavailable_reason
        });
    }
    if bar_open_proxy_runtime {
        runtime_result["execution_timing"] = json!({"mode":"next_bar_open_proxy"});
    }
    let mut response = json!({"cash_runtime":runtime_result});
    if let Some(evidence) = &terminal_outside { response["cash_runtime"]["terminal_decision"] = evidence.clone(); }
    if let Some(series) = &valuation_artifact {
        if valuation_unavailable_reason.is_none() {
            let by_bar:BTreeMap<_,_> = collector.rows.iter().map(|row|((row.stream_id.as_str(),row.session_label.as_str(),row.sequence),row)).collect();
            if by_bar.len() != collector.rows.len() { return Err(EngineRuntimeError::InvalidBundle("cash native source mapping ambiguous".into())); }
            let mut sources = BTreeMap::new();
            for bar in execution_bars {
                let row = by_bar.get(&(bar.stream_id.as_str(),bar.session_label.as_str(),bar.external_execution_sequence)).ok_or_else(||EngineRuntimeError::InvalidBundle("cash native source mapping missing".into()))?;
                if !cash_row_matches_source_bar(row, bar) || sources.insert(row.source_row_id.clone(), bar.clone()).is_some() {
                    return Err(EngineRuntimeError::InvalidBundle("cash native source mapping differs or is ambiguous".into()));
                }
            }
            phase("artifact_writes", "completed");
            phase("native_validation", "started");
            let validation=reader.with_source(|source| crate::result_validator::validate_cash_account_projection(
                ReducerConfig {scales:scales.clone(),initial_cash:account_atoms,identity:identity.clone()},&context,&cost,source,
                &sources,&valuation_series_rows,&lineage_rows,&snapshot.reducer,&manifest.seal.content_hash,&request.request_hash,&financial_digest,
                capability["raw_price_source"]["source_identity"].as_str().unwrap_or_default(),stock_basis_rows,true,request.simulation.account.dividend_settlement_policy.as_ref(),None,Some(request),None,None)
                .map_err(|e|EngineRuntimeError::Accounting(format!("cash native validation: {e:?}"))))?;
            phase("native_validation", "completed");
            phase("performance_export", "started");
            response["cash_performance"]=scheduled_actions::write_performance(request,manifest,&identity,&scales,account_atoms,&sources,&valuation_series_rows,
                &run_root,&validation,&series.artifact_file_sha256,&lineage_rows,if actions_enabled{Some(stock_basis_rows.values().filter(|row|row.scope=="execution_parent" && row.dividends.is_some_and(|v|v>0.0)).count())}else{None},Some(&json!({"dividend_reinvestment":reinvestments.summary()})),Some(bundle_root))?;
            phase("performance_export", "completed");
            response["cash_native_validation"]=serde_json::to_value(validation).map_err(|e|EngineRuntimeError::Accounting(e.to_string()))?;
        }
    }
    if let Some(series) = valuation_artifact {
        let nav_available = valuation_unavailable_reason.is_none()
            && !valuation_snapshots.is_empty()
            && valuation_snapshots.len() as u64 == expected_mark_count;
        let window = request.workflow.window.as_ref().ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "cash v3 valuation result requires a bounded workflow window".into(),
            )
        })?;
        response["cash_valuation_result"] = json!({
            "schema_version":"cash_valuation_result.v1",
            "result_type":"cash_valuation",
            "candidate_id":identity.candidate_id,
            "request_id":request.request_id,
            "request_hash":request.request_hash,
            "source_bundle_id":manifest.bundle_id,
            "source_content_hash":manifest.seal.content_hash,
            "currency":identity.base_currency,
            "valuation_model_id":"sealed_raw_bar_close_r1",
            "nav_status":if nav_available { "available" } else { "unavailable" },
            "series_complete":nav_available,
            "expected_mark_count":expected_mark_count.to_string(),
            "observed_mark_count":valuation_series_rows.len().to_string(),
            "window_start":window.start,
            "window_end":window.end,
            "final_nav_atoms":if nav_available { valuation_snapshots.last().map(|row| row["equity_atoms"].clone()).unwrap_or(Value::Null) } else { Value::Null },
            "terminal_position_open":snapshot.reducer.position.quantity > 0,
            "terminal_liquidation":false,
            "performance_claims":false,
            "total_return_status":"unavailable",
            "unavailable_reason":valuation_unavailable_reason,
            "artifacts":{
                "valuation_series":{
                    "schema_version":series.schema_version,
                    "path":series.path,
                    "manifest_path":series.manifest_path,
                    "sha256":series.artifact_file_sha256,
                    "manifest_sha256":series.manifest_sha256,
                    "row_count":series.row_count.to_string()
                }
            }
        });
    }
    if let Some(lineage) = fill_lineage {
        response["cash_ledger_result"] = json!({
            "schema_version": "cash_ledger_result.v1",
            "result_type": "cash_ledger_only",
            "candidate_id": identity.candidate_id,
            "request_id": request.request_id,
            "request_hash": request.request_hash,
            "source_bundle_id": manifest.bundle_id,
            "source_content_hash": manifest.seal.content_hash,
            "status": "filled",
            "currency": identity.base_currency,
            "starting_cash_atoms": account_atoms.to_string(),
            "cash_atoms": snapshot.reducer.cash.to_string(),
            "position_quantity_atoms": snapshot.reducer.position.quantity.to_string(),
            "position_basis_atoms": snapshot.reducer.position.gross_basis.to_string(),
            "realized_pnl_atoms": snapshot.reducer.position.realized.to_string(),
            "execution_source_row_id": evidence.source_row_id,
            "destination_row_id": evidence.source_row_id,
            "prior_capacity_source_row_id": evidence.capacity_source_row_id,
            "prior_capacity_source_identity": evidence.capacity_source_identity,
            "performance_claims": false,
            "artifacts": {
                "financial_events": {
                    "schema_version": artifact.schema_version,
                    "path": artifact.artifact_path,
                    "manifest_path": artifact.published_root.join("cash_financial_events.v1.manifest.json"),
                    "sha256": artifact.artifact_file_sha256,
                    "row_count": artifact.row_count,
                },
                "fill_lineage": {
                    "schema_version": lineage.schema_version,
                    "path": lineage.path,
                    "manifest_path": lineage.manifest_path,
                    "sha256": lineage.artifact_file_sha256,
                    "manifest_sha256": lineage.manifest_sha256,
                    "row_count": lineage.row_count,
                    "financial_artifact_sha256": lineage.financial_artifact_sha256,
                }
            }
        });
    }
    if let Some(ledger) = response.get_mut("cash_ledger_result") {
        ledger["trade_summary"] = execution_projection
            .get("trade_summary")
            .cloned()
            .unwrap_or_else(
                || json!({"available":false,"reason":"original_reducer_projection_unavailable"}),
            );
        if let Some(artifact) = execution_projection.get("artifact") {
            ledger["artifacts"]["execution_projection"] = artifact.clone();
        }
    }
    phase("cash_total", "completed");
    Ok(response)
}

/// Admit the next position transition on the existing matcher; the caller applies
/// the signal close mark before activating this order at the following open.
#[expect(clippy::too_many_arguments, reason = "Keep pricing evidence, source identity and eligibility cutoffs explicit at this boundary")]
fn admit_v3_transition<'a>(
    matcher: &mut ExecutionMatcher,
    request: &EngineRequestV2,
    capability: &Value,
    identity: &ReducerIdentity,
    scales: &ScaleSpec,
    rows: &'a [CashEvidenceRow],
    execution_bars: &[super::SourceBar],
    decision: &super::PreparedDecisionBar,
    destination_index: usize,
    held_quantity: i64,
    target: &ExactWeight,
) -> Result<Option<(MatchingEvent, &'a CashEvidenceRow)>, EngineRuntimeError> {
    let fail = |message: &str| EngineRuntimeError::InvalidBundle(message.to_string());
    let execution = execution_bars
        .get(destination_index)
        .ok_or_else(|| fail("cash transition has no strict next execution bar"))?;
    let submit_ns =
        parse_utc_nanos(&decision.available_timestamp).map_err(|error| fail(&error.to_string()))?;
    let activation_ns =
        parse_utc_nanos(&execution.bar_open_timestamp).map_err(|error| fail(&error.to_string()))?;
    if submit_ns >= activation_ns {
        return Err(fail(
            "cash transition must be submitted before the next open",
        ));
    }
    let matches = rows
        .iter()
        .filter(|row| cash_row_matches_source_bar(row, execution))
        .collect::<Vec<_>>();
    if matches.len() != 1 {
        return Err(fail(
            "cash transition requires unique sealed destination evidence",
        ));
    }
    let destination = matches[0];
    let capacity = rows
        .iter()
        .find(|row| row.source_row_id == destination.capacity_source_row_id)
        .ok_or_else(|| fail("cash transition prior capacity source is missing"))?;
    let activation = EventKey {
        effective_time: activation_ns,
        sequence: execution.external_execution_sequence,
    };
    validate_v3_destination_evidence(
        destination,
        capacity,
        execution,
        activation.clone(),
        capability,
    )
    .map_err(EngineRuntimeError::InvalidBundle)?;
    let reference_row = select_v3_reference_close(
        rows,
        execution_bars,
        &execution.stream_id,
        &identity.instrument,
        submit_ns,
        decision.source_execution_sequence,
        activation_ns,
        capability,
    )?;
    let reference = ReferenceQuote {
        price: reference_row.close_price,
        available_at: EventKey {
            effective_time: reference_row.available_ns,
            sequence: reference_row.sequence,
        },
        identity: identity.clone(),
    };
    let submitted_at = EventKey {
        effective_time: submit_ns,
        sequence: decision.source_execution_sequence,
    };
    let order_id = format!(
        "{}::cash-{}::{}",
        request.request_id,
        if held_quantity > 0 { "exit" } else { "entry" },
        decision.source_execution_sequence
    );
    let observed = DecisionClock::Observed {
        source_ns: parse_utc_nanos(&decision.event_timestamp).map_err(|error| fail(&error.to_string()))?,
        available_ns: submit_ns,
    };
    let binding = IntentBinding::new(identity, scales, observed, ExecutionAt::Open(activation_ns), false);
    let intent = if held_quantity > 0 {
        // A close means the exact remaining holding, not target sizing using an
        // earlier mark (which could otherwise under-sell or over-sell on a gap).
        let plan = UnifiedTargetIntent { phase: ExecutionPhase::Open, schedule: (), weights: held_quantity };
        let quantity = plan.compile_quantity(&binding).map_err(fail)?;
        ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
            event_id: format!("{order_id}::submit"),
            order_id,
            side: Side::Sell,
            quantity,
            submitted_at,
            activation: activation.clone(),
            reference,
            time_in_force: TimeInForce::IocMarket,
        }
    } else {
        let plan = UnifiedTargetIntent {
            phase: ExecutionPhase::Open, schedule: (), weights: target.clone(),
        };
        let order = plan.compile_order(&binding, order_id, submitted_at, activation.clone(), reference)
            .map_err(fail)?;
        match matcher
            .size_target_weight(order)
            .map_err(|error| {
                EngineRuntimeError::Accounting(format!("cash re-entry sizing: {error:?}"))
            })? {
            TargetSizingOutcome::Order { intent, .. } => intent,
            TargetSizingOutcome::NotSubmitted { .. } => return Ok(None),
        }
    };
    matcher.admit(intent).map_err(|error| {
        EngineRuntimeError::Accounting(format!("cash transition admission: {error:?}"))
    })?;
    Ok(Some((
        MatchingEvent {
            event_id: format!(
                "{}::match::{}",
                request.request_id, destination.source_row_id
            ),
            key: activation,
            raw_price: destination.open_price,
            capacity: Some(PriorCompletedCapacity {
                quantity: destination.capacity,
                completed_at: EventKey {
                    effective_time: destination.capacity_completed_ns,
                    sequence: capacity.sequence,
                },
                source_id: destination.capacity_source_row_id.clone(),
                identity: identity.clone(),
            }),
            identity: identity.clone(),
        },
        destination,
    )))
}

/// Publish the actual unchanged account for the existing zero-event early returns.
/// The same canonical context binds its empty digest; no Full curve is materialized.
#[expect(clippy::too_many_arguments, reason = "Keep pricing evidence, source identity and eligibility cutoffs explicit at this boundary")]
fn publish_no_trade_summary(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    capability: &Value,
    starting_cash_atoms: i64,
    reason: &str,
    output: Option<&str>,
    run_id: Option<&str>,
    existing_root: Option<&Path>,
    actual_snapshot: Option<&crate::cash_execution_matcher::MatcherSnapshot>,
    valuation: Option<&Value>,
) -> Result<Value, EngineRuntimeError> {
    let run_id = run_id
        .filter(|value| !value.is_empty())
        .unwrap_or(&request.request_id);
    let identity = ReducerIdentity {
        execution_id: request.request_id.clone(),
        candidate_id: request.strategy.strategy_id.clone(),
        account_id: request.request_id.clone(),
        strategy_id: request.strategy.strategy_id.clone(),
        base_currency: capability
            .get("base_currency")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .into(),
        instrument: request.data_requirements.symbols[0].clone(),
    };
    let scales = capability_scales(capability)?;
    let cost = capability_cost(capability)?;
    let initial = ExecutionMatcher::new_with_cost(
        ReducerConfig {
            scales: scales.clone(),
            initial_cash: starting_cash_atoms,
            identity: identity.clone(),
        },
        cost.clone(),
    )
    .map_err(|error| EngineRuntimeError::Accounting(format!("cash no-trade account: {error:?}")))?;
    let initial_snapshot = initial.snapshot().map_err(|error| {
        EngineRuntimeError::Accounting(format!("cash no-trade snapshot: {error:?}"))
    })?;
    let snapshot = actual_snapshot.unwrap_or(&initial_snapshot);
    if snapshot != &initial_snapshot {
        return Err(EngineRuntimeError::Accounting(
            "zero-event Summary account differs from initial snapshot".into(),
        ));
    }
    let owned_root;
    let root = if let Some(root) = existing_root {
        root
    } else {
        owned_root =
            Path::new(output.ok_or_else(|| {
                unsupported_value("cash Summary requires an artifact_output_dir")
            })?)
            .join("cash-runtime-v230")
            .join(safe_component(run_id));
        if let Some(parent) = owned_root.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
        }
        std::fs::create_dir(&owned_root).map_err(|error| {
            EngineRuntimeError::Accounting(format!(
                "cash run output must be new and unique: {error}"
            ))
        })?;
        &owned_root
    };
    let context = matcher_context(&identity, starting_cash_atoms, &scales, &cost);
    let digest = CanonicalEventDigest::new(&context)
        .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?
        .finish();
    let window = request
        .workflow
        .window
        .as_ref()
        .map(|window| format!("{}:{}", window.start, window.end))
        .unwrap_or_else(|| "unwindowed".into());
    let writer = CashFinancialArtifactWriter::open_with_retention(
        WriterConfig {
            run_id: run_id.into(),
            candidate_id: identity.candidate_id.clone(),
            stage_root: root.join("stage"),
            final_root: root.join("published"),
            page_cap: 8192,
            byte_cap: 32 * 1024 * 1024,
            provenance: CashArtifactProvenance {
                model_key: "cash_quantity.v230".into(),
                input_key: manifest.seal.content_hash.clone(),
                window_key: window,
                seed_key: request.request_id.clone(),
                build_key: request.request_hash.clone(),
                account_scope: identity.account_id.clone(),
                cost_scope: "request_bound_fixed_bps_slippage".into(),
                reservation_scope: "single_candidate_prior_capacity_ioc".into(),
            },
            expected_financial_digest: digest.clone(),
            expected_financial_count: 0,
        },
        true,
    )
    .map_err(|error| {
        EngineRuntimeError::Accounting(format!("cash zero-event Summary writer: {error:?}"))
    })?;
    let artifact = writer.finish_summary().map_err(|error| {
        EngineRuntimeError::Accounting(format!("cash zero-event Summary finish: {error:?}"))
    })?;
    let summary = json!({"schema_version":"cash_summary_result.v1","result_type":"cash_summary",
        "result_materialization":"summary_only","detail_available":false,"status":"no_trade","reason":reason,
        "candidate_id":identity.candidate_id,"request_id":request.request_id,"request_hash":request.request_hash,
        "source_bundle_id":manifest.bundle_id,"source_content_hash":manifest.seal.content_hash,
        "model":{"key":"cash_quantity.v230"},"currency":identity.base_currency,
        "financial_event_count":0,"financial_digest":digest,"starting_cash_atoms":starting_cash_atoms.to_string(),
        "terminal":{"cash_atoms":snapshot.reducer.cash.to_string(),"position_quantity_atoms":snapshot.reducer.position.quantity.to_string(),
            "position_basis_atoms":snapshot.reducer.position.gross_basis.to_string(),"realized_pnl_atoms":snapshot.reducer.position.realized.to_string(),
            "reserved_buy_cash_atoms":snapshot.reserved_buy_cash.to_string(),"reserved_sell_quantity_atoms":snapshot.reserved_sell_quantity.to_string()},
        "observed_mark_count":valuation.and_then(|v|v["observed_mark_count"].as_str()).unwrap_or("0"),
        "expected_mark_count":valuation.and_then(|v|v["expected_mark_count"].as_str()).unwrap_or("0"),
        "valuation_status":valuation.map(|v|v["nav_status"].clone()),
        "final_nav_atoms":valuation.map(|v|v["final_nav_atoms"].clone()).unwrap_or_else(||json!(snapshot.reducer.cash.to_string())),
        "performance_claims":false,"financial_artifact":artifact,
        "execution_projection":{"available":true,"detail_available":false,"row_count":0,
            "trade_summary":{"available":true,"completed_count":0,"open_count":0,"winning_count":0,"completed_net_realized_atoms":"0",
                "net_source":"original_cash_reducer_realized_delta_including_allocated_entry_and_exit_fees.v1"}}});
    std::fs::write(
        root.join("cash_summary_result.v1.json"),
        serde_json::to_vec_pretty(&summary)
            .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?,
    )
    .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    Ok(json!({"cash_summary_result":summary}))
}

fn no_trade_result(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    capability: &Value,
    starting_cash_atoms: i64,
    reason: &str,
) -> Value {
    let candidate_id = request.strategy.strategy_id.clone();
    let currency = capability
        .get("base_currency")
        .and_then(Value::as_str)
        .unwrap_or_default();
    json!({
        "cash_runtime": {
            "model": {"key": "cash_quantity.v230"},
            "status": "no_trade",
            "reason": reason,
            "request_hash": request.request_hash,
            "financial_event_count": 0,
            "source_bundle_id": manifest.bundle_id
        },
        "cash_ledger_result": {
            "schema_version": "cash_ledger_result.v1",
            "result_type": "cash_ledger_only",
            "candidate_id": candidate_id,
            "request_id": request.request_id,
            "request_hash": request.request_hash,
            "source_bundle_id": manifest.bundle_id,
            "source_content_hash": manifest.seal.content_hash,
            "status": "no_trade",
            "currency": currency,
            "starting_cash_atoms": starting_cash_atoms.to_string(),
            "cash_atoms": starting_cash_atoms.to_string(),
            "position_quantity_atoms": "0",
            "position_basis_atoms": "0",
            "performance_claims": false,
            "artifacts": {}
        }
    })
}

#[expect(clippy::too_many_arguments, reason = "Keep pricing evidence, source identity and eligibility cutoffs explicit at this boundary")]
fn materialize_no_entry_v3_valuation(
    response: &mut Value,
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    capability: &Value,
    starting_cash_atoms: i64,
    evidence_rows: &[CashEvidenceRow],
    execution_bars: &[super::SourceBar],
    artifact_output_dir: Option<&str>,
    artifact_run_id: Option<&str>,
    summary_only: bool,
) -> Result<Vec<CashValuationSeriesRow>, EngineRuntimeError> {
    let window = request.workflow.window.as_ref().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest(
            "cash v3 valuation requires a bounded workflow window".into(),
        )
    })?;
    let score_bars = execution_bars
        .iter()
        .filter(|bar| bar.session_label >= window.start && bar.session_label <= window.end)
        .collect::<Vec<_>>();
    let expected_mark_count = u64::try_from(score_bars.len())
        .map_err(|_| EngineRuntimeError::Accounting("cash valuation mark count overflow".into()))?;
    if score_bars.is_empty() {
        return Err(EngineRuntimeError::InvalidBundle(
            "cash v3 valuation score window has no execution sessions".into(),
        ));
    }
    let price_source_identity = capability
        .get("raw_price_source")
        .and_then(|value| value.get("source_identity"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let currency = capability
        .get("base_currency")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let currency_source_identity = capability
        .get("settlement_currency_source")
        .and_then(|value| value.get("source_identity"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let evidence_lookup = CashEvidenceLookup::new(evidence_rows);
    let mut snapshots = Vec::new();
    let mut series_rows = Vec::new();
    let mut unavailable_reason = None;
    for bar in &score_bars {
        let row = evidence_lookup.legal_mark(
            bar,
            price_source_identity,
            currency,
            currency_source_identity,
        );
        let next_open_ns = execution_bars
            .iter()
            .find(|next_bar| next_bar.session_label > bar.session_label)
            .and_then(|next_bar| parse_utc_nanos(&next_bar.bar_open_timestamp).ok());
        let timely = row
            .is_some_and(|row| next_open_ns.is_none_or(|next_open| row.available_ns < next_open));
        let Some(row) = row.filter(|_| timely) else {
            unavailable_reason = Some(if row.is_some() {
                "required_close_available_after_next_session_open"
            } else {
                "required_mark_source_missing_invalid_or_ambiguous"
            });
            break;
        };
        let event_id = format!(
            "{}::valuation_mark:{}:{}",
            request.request_id,
            row.source_row_id.len(),
            row.source_row_id
        );
        snapshots.push(json!({
            "event_id":event_id,
            "source_row_id":row.source_row_id,
            "source_event_time_ns":row.event_ns,
            "available_time_ns":row.available_ns,
            "raw_price_source_identity":row.raw_price_source,
            "price_basis":row.price_basis,
            "corporate_action_status":row.corporate_action_status,
            "currency":row.currency,
            "currency_source_identity":row.currency_source_identity,
            "price_scale":row.price_scale,
            "mark_price_atoms":row.close_price.to_string(),
            "sequence_decimal":row.sequence.to_string(),
            "cash_atoms":starting_cash_atoms.to_string(),
            "position_quantity_atoms":"0",
            "market_value_atoms":"0",
            "unrealized_atoms":"0",
            "equity_atoms":starting_cash_atoms.to_string()
        }));
        series_rows.push(CashValuationSeriesRow {
        positions: None,            stable_mark_event_id: event_id,
            source_row_id: row.source_row_id.clone(),
            source_identity: row.raw_price_source.clone(),
            event_time_ns: row.event_ns.to_string(),
            available_time_ns: row.available_ns.to_string(),
            sequence_decimal: row.sequence.to_string(),
            mark_price_atoms: row.close_price.to_string(),
            cash_atoms: starting_cash_atoms.to_string(),
            position_quantity_atoms: "0".into(),
            position_basis_atoms: "0".into(),
            entry_fee_pool_atoms: "0".into(),
            market_value_atoms: "0".into(),
            receivable_atoms: "0".into(),
            unrealized_atoms: "0".into(),
            nav_atoms: starting_cash_atoms.to_string(),
            currency: row.currency.clone(),
            currency_source_identity: row.currency_source_identity.clone(),
            price_scale: row.price_scale.to_string(),
            price_basis: row.price_basis.clone(),
            corporate_action_status: row.corporate_action_status.clone(),
        });
    }
    let series_complete = unavailable_reason.is_none()
        && !series_rows.is_empty()
        && series_rows.len() as u64 == expected_mark_count;
    if summary_only {
        response["cash_valuation_result"] = json!({
            "nav_status":if series_complete {"available"} else {"unavailable"},
            "series_complete":series_complete,"expected_mark_count":expected_mark_count.to_string(),
            "observed_mark_count":series_rows.len().to_string(),"unavailable_reason":unavailable_reason,
            "final_nav_atoms":if series_complete {json!(starting_cash_atoms.to_string())} else {Value::Null}
        });
        return Ok(series_rows);
    }
    let run_id = artifact_run_id
        .filter(|value| !value.is_empty())
        .unwrap_or(&request.request_id);
    let output = artifact_output_dir
        .ok_or_else(|| unsupported_value("cash execution requires an artifact_output_dir"))?;
    let run_root = Path::new(output)
        .join("cash-runtime-v230")
        .join(safe_component(run_id));
    if let Some(parent) = run_root.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    }
    std::fs::create_dir(&run_root).map_err(|error| {
        EngineRuntimeError::Accounting(format!("cash run output must be new and unique: {error}"))
    })?;
    let series = write_cash_valuation_series(
        &run_root,
        run_id,
        &request.strategy.strategy_id,
        &request.request_id,
        &request.request_hash,
        &manifest.bundle_id,
        &manifest.seal.content_hash,
        "sealed_raw_bar_close_r1",
        series_complete,
        expected_mark_count,
        &series_rows,
    )
    .map_err(|error| {
        EngineRuntimeError::Accounting(format!("cash valuation series publish failed: {error:?}"))
    })?;
    let status = if series_complete {
        "available"
    } else {
        "unavailable"
    };
    let final_nav_atoms = if series_complete {
        json!(starting_cash_atoms.to_string())
    } else {
        Value::Null
    };
    response["cash_runtime"]["valuation"] = json!({
        "status":status,
        "model":"sealed_raw_bar_close_r1",
        "snapshots":snapshots,
        "open_position":false,
        "terminal_liquidation":false,
        "unavailable_reason":unavailable_reason
    });
    response["cash_valuation_result"] = json!({
        "schema_version":"cash_valuation_result.v1",
        "result_type":"cash_valuation",
        "candidate_id":request.strategy.strategy_id,
        "request_id":request.request_id,
        "request_hash":request.request_hash,
        "source_bundle_id":manifest.bundle_id,
        "source_content_hash":manifest.seal.content_hash,
        "currency":currency,
        "valuation_model_id":"sealed_raw_bar_close_r1",
        "nav_status":status,
        "series_complete":series_complete,
        "expected_mark_count":expected_mark_count.to_string(),
        "observed_mark_count":series_rows.len().to_string(),
        "window_start":window.start,
        "window_end":window.end,
        "final_nav_atoms":final_nav_atoms,
        "terminal_position_open":false,
        "terminal_liquidation":false,
        "performance_claims":false,
        "total_return_status":"unavailable",
        "unavailable_reason":unavailable_reason,
        "artifacts":{
            "valuation_series":{
                "schema_version":series.schema_version,
                "path":series.path,
                "manifest_path":series.manifest_path,
                "sha256":series.artifact_file_sha256,
                "manifest_sha256":series.manifest_sha256,
                "row_count":series.row_count.to_string()
            }
        }
    });
    Ok(series_rows)
}

#[expect(clippy::too_many_arguments, reason = "Keep pricing evidence, source identity and eligibility cutoffs explicit at this boundary")]
fn publish_no_entry_full_performance(
    response: &mut Value, request: &EngineRequestV2, manifest: &MarketDataBundleV3,
    capability: &Value, initial_cash: i64, rows: &[CashEvidenceRow],
    bars: &[super::SourceBar], stock: &BTreeMap<String, crate::market_data_kernel::StockBasisRow>,
    bundle_root: &str, output: Option<&str>, artifact_run_id: Option<&str>,
    valuation_rows: &[CashValuationSeriesRow],
) -> Result<(), EngineRuntimeError> {
    let fail = |message: String| EngineRuntimeError::Accounting(message);
    if response["cash_valuation_result"]["series_complete"] != true || valuation_rows.is_empty() {
        return Err(fail("cash no-entry full result requires complete sealed valuation".into()));
    }
    let scales = capability_scales(capability)?;
    let cost = capability_cost(capability)?;
    let identity = ReducerIdentity {
        execution_id: request.request_id.clone(), candidate_id: request.strategy.strategy_id.clone(),
        account_id: request.request_id.clone(), strategy_id: request.strategy.strategy_id.clone(),
        base_currency: capability["base_currency"].as_str().unwrap_or_default().into(),
        instrument: request.data_requirements.symbols[0].clone(),
    };
    let run_id = artifact_run_id.filter(|v| !v.is_empty()).unwrap_or(&request.request_id);
    let root = Path::new(output.ok_or_else(|| fail("cash no-entry output missing".into()))?)
        .join("cash-runtime-v230").join(safe_component(run_id));
    let (journal, sink) = PrivateCashJournal::open(request, ResultMaterializationV1::Full)?;
    let config = ReducerConfig { scales: scales.clone(), initial_cash, identity: identity.clone() };
    let mut matcher = ExecutionMatcher::new_with_cost_and_sink(config.clone(), cost.clone(), sink)
        .map_err(|e| fail(format!("cash no-entry matcher: {e:?}")))?;
    let evidence: BTreeMap<_, _> = rows.iter().map(|row| (row.source_row_id.as_str(), row)).collect();
    if evidence.len() != rows.len() { return Err(fail("cash no-entry valuation source is ambiguous".into())); }
    let mut marked_rows = Vec::new();
    let mut marked_snapshots = Vec::new();
    for expected in valuation_rows {
        let row = evidence.get(expected.source_row_id.as_str())
            .ok_or_else(|| fail("cash no-entry valuation source missing".into()))?;
        if let Some(reason) = apply_v3_valuation_mark(&mut matcher, &request.request_id, row, &mut marked_snapshots, &mut marked_rows)? {
            return Err(fail(format!("cash no-entry valuation unavailable: {reason}")));
        }
    }
    if marked_rows != valuation_rows { return Err(fail("cash no-entry marked valuation differs from sealed series".into())); }
    let snapshot = matcher.snapshot().map_err(|e| fail(format!("cash no-entry snapshot: {e:?}")))?;
    if snapshot.reducer.cash != initial_cash || snapshot.reducer.position.quantity != 0
        || snapshot.reserved_buy_cash != 0 || snapshot.reserved_sell_quantity != 0 {
        return Err(fail("cash no-entry account is not initial and flat".into()));
    }
    let reader = journal.reader(&matcher)?;
    drop(matcher);
    let context = matcher_context(&identity, initial_cash, &scales, &cost);
    let (count, digest, retained) = reader.with_source(|source| publish_financial_artifact(
        &root, source, &context, run_id, &identity, manifest, request, ResultMaterializationV1::Full,
    ))?;
    if count != valuation_rows.len() as u64 { return Err(fail("cash no-entry journal mark count differs".into())); }
    let RetainedCashArtifact::Full(artifact) = retained else { return Err(fail("cash no-entry full artifact missing".into())); };
    let projection = reader.with_source(|journal| {
        let source = journal.open().map_err(|e| fail(e.to_string()))?;
        crate::cash_financial_artifact_writer::write_cash_execution_projection(
            &source, &artifact.published_root, run_id, &identity.candidate_id, &manifest.seal.content_hash,
            &digest, Some(&artifact.artifact_file_sha256), false,
        ).map_err(|e| fail(format!("cash no-entry projection: {e:?}")))
    })?;
    let lineage = Vec::new();
    let fill_lineage = write_cash_fill_lineage(&artifact.published_root, run_id, &identity.candidate_id,
        &manifest.seal.content_hash, &artifact.artifact_file_sha256, &lineage)
        .map_err(|e| fail(format!("cash no-entry lineage: {e:?}")))?;
    let by_bar: BTreeMap<_, _> = rows.iter().map(|row| ((row.stream_id.as_str(), row.session_label.as_str(), row.sequence), row)).collect();
    if by_bar.len() != rows.len() { return Err(fail("cash no-entry source mapping ambiguous".into())); }
    let mut sources = BTreeMap::new();
    for bar in bars {
        let row = by_bar.get(&(bar.stream_id.as_str(), bar.session_label.as_str(), bar.external_execution_sequence))
            .ok_or_else(|| fail("cash no-entry source mapping missing".into()))?;
        if !cash_row_matches_source_bar(row, bar) || sources.insert(row.source_row_id.clone(), bar.clone()).is_some() {
            return Err(fail("cash no-entry source mapping differs".into()));
        }
    }
    let validation = reader.with_source(|source| crate::result_validator::validate_cash_account_projection(
        config, &context, &cost, source, &sources, valuation_rows, &lineage, &snapshot.reducer,
        &manifest.seal.content_hash, &request.request_hash, &digest,
        capability["raw_price_source"]["source_identity"].as_str().unwrap_or_default(), stock, true,
        request.simulation.account.dividend_settlement_policy.as_ref(), None, Some(request), None, None,
    ).map_err(|e| fail(format!("cash no-entry native validation: {e:?}"))))?;
    let series_hash = response["cash_valuation_result"]["artifacts"]["valuation_series"]["sha256"]
        .as_str().ok_or_else(|| fail("cash no-entry valuation hash missing".into()))?;
    let performance = scheduled_actions::write_performance(request, manifest, &identity, &scales, initial_cash,
        &sources, valuation_rows, &root, &validation, series_hash, &lineage,
        Some(stock.values().filter(|row| row.scope == "execution_parent" && row.dividends.is_some_and(|v| v > 0.0)).count()),
        None, Some(bundle_root))?;
    response["cash_runtime"]["financial_digest"] = json!(digest);
    response["cash_runtime"]["financial_event_count"] = json!(count);
    response["cash_runtime"]["execution_projection"] = projection.clone();
    response["cash_ledger_result"]["trade_summary"] = projection["trade_summary"].clone();
    response["cash_ledger_result"]["artifacts"] = json!({
        "financial_events":{"schema_version":artifact.schema_version,"path":artifact.artifact_path,
            "manifest_path":artifact.published_root.join("cash_financial_events.v1.manifest.json"),"sha256":artifact.artifact_file_sha256,"row_count":artifact.row_count},
        "fill_lineage":{"schema_version":fill_lineage.schema_version,"path":fill_lineage.path,"manifest_path":fill_lineage.manifest_path,
            "sha256":fill_lineage.artifact_file_sha256,"manifest_sha256":fill_lineage.manifest_sha256,"row_count":fill_lineage.row_count,
            "financial_artifact_sha256":fill_lineage.financial_artifact_sha256},
        "execution_projection":projection["artifact"],
    });
    response["cash_native_validation"] = serde_json::to_value(validation).map_err(|e| fail(e.to_string()))?;
    response["cash_performance"] = performance;
    Ok(())
}

fn validate_activation_evidence(
    execution: &CashEvidenceRow,
    capacity_source: &CashEvidenceRow,
    activation: EventKey,
) -> Result<(), String> {
    if execution.event_ns != activation.effective_time
        || execution.available_ns > activation.effective_time
        || execution.sequence != activation.sequence
    {
        return Err(
            "cash execution raw-price evidence does not match and prove availability at the activation key"
                .into(),
        );
    }
    if execution.capacity_completed_ns >= activation.effective_time
        || capacity_source.event_ns != execution.capacity_completed_ns
        || capacity_source.available_ns > activation.effective_time
        || (capacity_source.event_ns, capacity_source.sequence)
            >= (activation.effective_time, activation.sequence)
    {
        return Err(
            "cash prior-capacity evidence is not complete and available before the activation key"
                .into(),
        );
    }
    Ok(())
}

pub(super) fn validate_v3_evidence(
    rows: &[CashEvidenceRow],
    symbol: &str,
    capability: &Value,
    manifest: &MarketDataBundleV3,
) -> Result<(), EngineRuntimeError> {
    let price = capability
        .get("raw_price_source")
        .ok_or_else(|| unsupported_value("cash v3 raw price source identity is missing"))?;
    let capacity = capability
        .get("capacity_policy")
        .ok_or_else(|| unsupported_value("cash v3 prior capacity policy is missing"))?;
    let currency = capability
        .get("settlement_currency_source")
        .ok_or_else(|| unsupported_value("cash v3 settlement currency source is missing"))?;
    let expected_price_identity = price
        .get("source_identity")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let expected_currency_identity = currency
        .get("source_identity")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let expected_instrument = currency
        .get("instrument")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if expected_price_identity.is_empty()
        || price.get("basis").and_then(Value::as_str) != Some("raw_tradable")
        || price.get("instrument_price_field").and_then(Value::as_str) != Some("close")
        || price.get("execution_price_field").and_then(Value::as_str) != Some(if matches!(capability["execution_timing"]["reference_policy"].as_str(), Some("previous_completed_close" | "decision_completed_close")) { "close" } else { "open" })
        || expected_currency_identity.is_empty()
        || expected_instrument.is_empty()
        || expected_instrument != symbol
        || (manifest.execution_stream.price_basis != crate::engine_request::BarPriceBasisV1::Raw && manifest.tables.stock_basis_action_evidence.is_none())
    {
        return unsupported(
            "cash v3 requires explicit raw close reference and open outcome sources",
        );
    }
    let scales = capability_scales(capability)?;
    let restoring=crate::market_data_kernel::stock_share_units::restores(&capability["stock_price_basis_policy"]);
    for (index, row) in rows.iter().enumerate() {
        if row.restored_share_units!=restoring {return unsupported("cash source restoration policy differs");}
        if row.source_row_id.is_empty()
            || row.stream_id.is_empty()
            || row.instrument_id != expected_instrument
            || row.symbol != symbol
            || row.raw_price_source != expected_price_identity
            || row.currency_source_identity != expected_currency_identity
            || !row.evidence_v2
            || row.price_basis != "raw_tradable"
            || row.corporate_action_status != if manifest.tables.stock_basis_action_evidence.is_some() { "stock_basis_action_evidence" } else { "none" }
            || row.price_scale != scales.price_scale as i64
            || row.price_increment != scales.price_increment
            || row.quantity_scale != scales.quantity_scale as i64
            || row.quantity_increment != scales.quantity_increment
            || row.money_scale != scales.money_scale as i64
            || row.money_increment != scales.money_increment
            || row.currency
                != capability
                    .get("base_currency")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
            || row.available_ns < row.event_ns
            || row.open_price <= 0
            || row.close_price <= 0
            || row.capacity < 0
            || !valid_capacity_provenance(rows, index)
            || row.capacity_source_row_id.is_empty()
            || row.capacity_source_identity.is_empty()
        {
            return Err(EngineRuntimeError::InvalidBundle(
                "cash v3 evidence source identity, raw price, currency, scales, or prior capacity failed closed".into(),
            ));
        }
        if capacity.get("kind").and_then(Value::as_str) != Some("prior_completed_bar") {
            return unsupported("cash v3 supports only explicit prior completed bar capacity");
        }
    }
    Ok(())
}

pub(super) fn validate_v3_destination_evidence(
    execution: &CashEvidenceRow,
    capacity_source: &CashEvidenceRow,
    destination_bar: &super::SourceBar,
    destination_open: EventKey,
    capability: &Value,
) -> Result<(), String> {
    let event_ns =
        parse_utc_nanos(&destination_bar.event_timestamp).map_err(|error| error.to_string())?;
    let available_ns =
        parse_utc_nanos(&destination_bar.available_timestamp).map_err(|error| error.to_string())?;
    let price_scale = capability
        .get("price_scale")
        .and_then(Value::as_i64)
        .ok_or_else(|| "cash v3 price scale is missing".to_string())?;
    if !execution.evidence_v2
        || execution.stream_id != destination_bar.stream_id
        || execution.session_label != destination_bar.session_label
        || execution.sequence != destination_bar.external_execution_sequence
        || execution.event_ns != event_ns
        || execution.available_ns != available_ns
        || !cash_row_open_matches_bar(execution, price_scale, destination_bar.open)
    {
        return Err(
            "cash v3 destination open atoms do not match the exact sealed execution row".into(),
        );
    }
    if (execution.capacity_completed_ns > destination_open.effective_time
        || (execution.capacity_completed_ns == destination_open.effective_time
            && capability["schema_version"] != "cash_quantity_execution.v4"))
        || capacity_source.event_ns != execution.capacity_completed_ns
        || capacity_source.available_ns > destination_open.effective_time
        || capacity_source.sequence >= execution.sequence
        || capacity_source.stream_id != execution.stream_id
        || capacity_source.symbol != execution.symbol
        || capacity_source.instrument_id != execution.instrument_id
        || capacity_source.capacity_source_identity != execution.capacity_source_identity
    {
        return Err(
            "cash v3 destination open has no strictly prior available capacity source".into(),
        );
    }
    Ok(())
}

#[expect(clippy::too_many_arguments, reason = "Keep pricing evidence, source identity and eligibility cutoffs explicit at this boundary")]
fn select_v3_reference_close<'a>(
    rows: &'a [CashEvidenceRow],
    execution_bars: &[super::SourceBar],
    execution_stream_id: &str,
    symbol: &str,
    submit_ns: i64,
    decision_sequence: u64,
    destination_open_ns: i64,
    capability: &Value,
) -> Result<&'a CashEvidenceRow, EngineRuntimeError> {
    let candidates = rows
        .iter()
        .filter(|row| {
            row.evidence_v2
                && row.stream_id == execution_stream_id
                && row.symbol == symbol
                && row.instrument_id == symbol
                && row.sequence <= decision_sequence
                && row.available_ns <= submit_ns
                && (row.available_ns, row.sequence) <= (submit_ns, decision_sequence)
                && row.event_ns < destination_open_ns
        })
        .collect::<Vec<_>>();
    let reference = candidates
        .iter()
        .copied()
        .max_by_key(|row| (row.available_ns, row.sequence))
        .ok_or_else(|| {
            EngineRuntimeError::InvalidBundle(
                "cash v3 has no exact prior close atoms available by submit time".into(),
            )
        })?;
    let latest_key = (reference.available_ns, reference.sequence);
    if candidates
        .iter()
        .filter(|row| (row.available_ns, row.sequence) == latest_key)
        .count()
        != 1
    {
        return Err(EngineRuntimeError::InvalidBundle(
            "cash v3 prior close reference is ambiguous".into(),
        ));
    }
    let parent_bars = execution_bars
        .iter()
        .filter(|bar| cash_row_matches_source_bar(reference, bar))
        .collect::<Vec<_>>();
    if parent_bars.len() != 1 {
        return Err(EngineRuntimeError::InvalidBundle(
            "cash v3 prior close source row does not join to one sealed execution bar".into(),
        ));
    }
    let parent = parent_bars[0];
    let price_scale = capability
        .get("price_scale")
        .and_then(Value::as_i64)
        .ok_or_else(|| unsupported_value("cash v3 price scale is missing"))?;
    if !cash_row_close_matches_bar(reference, price_scale, parent.close) {
        return Err(EngineRuntimeError::InvalidBundle(
            "cash v3 prior close atoms disagree with their sealed execution bar".into(),
        ));
    }
    Ok(reference)
}

pub(super) fn cash_row_matches_source_bar(row: &CashEvidenceRow, bar: &super::SourceBar) -> bool {
    let Ok(event_ns) = parse_utc_nanos(&bar.event_timestamp) else {
        return false;
    };
    let Ok(available_ns) = parse_utc_nanos(&bar.available_timestamp) else {
        return false;
    };
    row.stream_id == bar.stream_id
        && row.session_label == bar.session_label
        && row.sequence == bar.external_execution_sequence
        && row.event_ns == event_ns
        && row.available_ns == available_ns
}

type CashIdentity = (String, String, u64, i64, i64);

fn cash_row_key(row: &CashEvidenceRow) -> CashIdentity {
    (row.stream_id.clone(), row.session_label.clone(), row.sequence, row.event_ns, row.available_ns)
}

fn cash_bar_key(bar: &super::SourceBar) -> Option<CashIdentity> {
    Some((bar.stream_id.clone(), bar.session_label.clone(), bar.external_execution_sequence,
        parse_utc_nanos(&bar.event_timestamp).ok()?, parse_utc_nanos(&bar.available_timestamp).ok()?))
}

struct CashEvidenceLookup<'a> { rows: BTreeMap<CashIdentity, Vec<&'a CashEvidenceRow>> }
impl<'a> CashEvidenceLookup<'a> {
    fn new(rows: &'a [CashEvidenceRow]) -> Self {
        let mut indexed: BTreeMap<CashIdentity, Vec<&CashEvidenceRow>> = BTreeMap::new();
        for row in rows { indexed.entry(cash_row_key(row)).or_default().push(row); }
        Self { rows: indexed }
    }
    fn legal_mark(&self, bar: &super::SourceBar, price_source_identity: &str, currency: &str, currency_source_identity: &str) -> Option<&'a CashEvidenceRow> {
        let matches = self.rows.get(&cash_bar_key(bar)?)?;
        if matches.len() != 1 { return None; }
        valid_mark(matches[0], bar, price_source_identity, currency, currency_source_identity)
    }
}

fn valid_mark<'a>(row: &'a CashEvidenceRow, bar: &super::SourceBar, price_source_identity: &str, currency: &str, currency_source_identity: &str) -> Option<&'a CashEvidenceRow> {
    (row.evidence_v2 && row.price_basis == "raw_tradable"
        && matches!(row.corporate_action_status.as_str(), "none" | "stock_basis_action_evidence")
        && row.raw_price_source == price_source_identity && row.currency == currency
        && row.currency_source_identity == currency_source_identity
        && cash_row_close_matches_bar(row, row.price_scale, bar.close)).then_some(row)
}

#[cfg(test)]
fn v3_legal_mark_row<'a>(
    rows: &'a [CashEvidenceRow],
    bar: &super::SourceBar,
    price_source_identity: &str,
    currency: &str,
    currency_source_identity: &str,
) -> Option<&'a CashEvidenceRow> {
    let matching_rows = rows
        .iter()
        .filter(|row| cash_row_matches_source_bar(row, bar))
        .collect::<Vec<_>>();
    if matching_rows.len() != 1 {
        return None;
    }
    let row = matching_rows[0];
    valid_mark(row, bar, price_source_identity, currency, currency_source_identity)
}

pub(super) fn apply_v3_valuation_mark(
    matcher: &mut ExecutionMatcher,
    request_id: &str,
    row: &CashEvidenceRow,
    valuation_snapshots: &mut Vec<Value>,
    valuation_series_rows: &mut Vec<CashValuationSeriesRow>,
) -> Result<Option<&'static str>, EngineRuntimeError> {
    let event_key = EventKey {
        effective_time: row.available_ns,
        sequence: row.sequence,
    };
    let event_id = format!(
        "{}::valuation_mark:{}:{}",
        request_id,
        row.source_row_id.len(),
        row.source_row_id
    );
    matcher
        .apply_mark(&event_id, event_key, Some(row.close_price))
        .map_err(|error| {
            EngineRuntimeError::Accounting(format!("cash valuation mark failed closed: {error:?}"))
        })?;
    let marked = matcher.snapshot().map_err(|error| {
        EngineRuntimeError::Accounting(format!("cash valuation snapshot failed: {error:?}"))
    })?;
    let (cash, market_value, unrealized, equity) = match marked.reducer.valuation {
        ValuationSnapshot::Available {
            cash,
            market_value,
            unrealized,
            equity,
        } => (cash, market_value, unrealized, equity),
        ValuationSnapshot::Unavailable { reason, .. } => return Ok(Some(reason)),
    };
    valuation_snapshots.push(json!({
        "event_id":event_id,
        "source_row_id":row.source_row_id,
        "source_event_time_ns":row.event_ns,
        "available_time_ns":row.available_ns,
        "raw_price_source_identity":row.raw_price_source,
        "price_basis":row.price_basis,
        "corporate_action_status":row.corporate_action_status,
        "currency":row.currency,
        "currency_source_identity":row.currency_source_identity,
        "price_scale":row.price_scale,
        "mark_price_atoms":row.close_price.to_string(),
        "sequence_decimal":row.sequence.to_string(),
        "cash_atoms":cash.to_string(),
        "position_quantity_atoms":marked.reducer.position.quantity.to_string(),
        "market_value_atoms":market_value.to_string(),
        "unrealized_atoms":unrealized.to_string(),
        "equity_atoms":equity.to_string()
    }));
    valuation_series_rows.push(CashValuationSeriesRow {
        positions: None,        stable_mark_event_id: event_id,
        source_row_id: row.source_row_id.clone(),
        source_identity: row.raw_price_source.clone(),
        event_time_ns: row.event_ns.to_string(),
        available_time_ns: row.available_ns.to_string(),
        sequence_decimal: row.sequence.to_string(),
        mark_price_atoms: row.close_price.to_string(),
        cash_atoms: cash.to_string(),
        position_quantity_atoms: marked.reducer.position.quantity.to_string(),
        position_basis_atoms: marked.reducer.position.gross_basis.to_string(),
        entry_fee_pool_atoms: marked.reducer.position.entry_fee_pool.to_string(),
        market_value_atoms: market_value.to_string(),
        receivable_atoms: marked.reducer.corporate_action_receivable_atoms.to_string(),
        unrealized_atoms: unrealized.to_string(),
        nav_atoms: equity.to_string(),
        currency: row.currency.clone(),
        currency_source_identity: row.currency_source_identity.clone(),
        price_scale: row.price_scale.to_string(),
        price_basis: row.price_basis.clone(),
        corporate_action_status: row.corporate_action_status.clone(),
    });
    Ok(None)
}

fn cash_row_open_matches_bar(row: &CashEvidenceRow, scale: i64, price: f64) -> bool {
    if row.restored_share_units {return cash_atoms_match_bar_price(row.open_price,scale,price);}
    row.source_open_bits.map_or_else(
        || cash_atoms_match_bar_price(row.open_price, scale, price),
        |bits| bits == price.to_bits(),
    )
}

pub(super) fn cash_row_close_matches_bar(row: &CashEvidenceRow, scale: i64, price: f64) -> bool {
    if row.restored_share_units {return cash_atoms_match_bar_price(row.close_price,scale,price);}
    row.source_close_bits.map_or_else(
        || cash_atoms_match_bar_price(row.close_price, scale, price),
        |bits| bits == price.to_bits(),
    )
}

fn parse_source_f64_bits(value: &str) -> Result<u64, String> {
    if value.len() != 16 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("cash evidence source Float64 bits must be 16 hexadecimal characters".into());
    }
    u64::from_str_radix(value, 16)
        .map_err(|error| format!("cash evidence source Float64 bits are invalid: {error}"))
}

fn cash_atoms_match_bar_price(raw_atoms: i64, price_scale: i64, price: f64) -> bool {
    let Ok(scale) = u32::try_from(price_scale) else {
        return false;
    };
    if scale > 9 || raw_atoms <= 0 || !price.is_finite() || price <= 0.0 {
        return false;
    }
    let digits = raw_atoms.to_string();
    let decimal = if scale == 0 {
        digits
    } else {
        let scale = scale as usize;
        if digits.len() > scale {
            let split = digits.len() - scale;
            format!("{}.{}", &digits[..split], &digits[split..])
        } else {
            format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
        }
    };
    decimal
        .parse::<f64>()
        .is_ok_and(|expected| expected.to_bits() == price.to_bits())
}

fn validate_v2_capacity_evidence(
    rows: &[CashEvidenceRow],
    symbol: &str,
    execution_stream_id: &str,
    capability: &Value,
) -> Result<(), EngineRuntimeError> {
    let currency = capability
        .get("settlement_currency_source")
        .ok_or_else(|| unsupported_value("settlement currency source identity is missing"))?;
    let expected_currency_identity = currency
        .get("source_identity")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let capacity_policy = capability
        .get("capacity_policy")
        .ok_or_else(|| unsupported_value("prior capacity policy is missing"))?;
    let base_currency = capability
        .get("base_currency")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let scales = capability_scales(capability)?;
    if expected_currency_identity.is_empty()
        || base_currency.is_empty()
        || capacity_policy.get("kind").and_then(Value::as_str) != Some("prior_completed_bar")
    {
        return unsupported("v2 requires explicit currency and prior-capacity identities");
    }
    for (index, row) in rows.iter().enumerate() {
        if row.source_row_id.is_empty()
            || row.stream_id.is_empty()
            || row.stream_id != execution_stream_id
            || row.instrument_id != symbol
            || row.symbol != symbol
            || row.currency_source_identity != expected_currency_identity
            || row.currency != base_currency
            || row.price_scale != scales.price_scale as i64
            || row.price_increment != scales.price_increment
            || row.quantity_scale != scales.quantity_scale as i64
            || row.quantity_increment != scales.quantity_increment
            || row.money_scale != scales.money_scale as i64
            || row.money_increment != scales.money_increment
            || row.available_ns < row.event_ns
            || row.raw_price <= 0
            || row.capacity < 0
            || row.raw_price_source.trim().is_empty()
            || row.price_basis != "raw_tradable"
            || row.corporate_action_status != "none"
            || row.capacity_source_row_id.is_empty()
            || row.capacity_source_identity.is_empty()
            || !valid_capacity_provenance(rows, index)
        {
            return Err(EngineRuntimeError::InvalidBundle(
                "cash v2 prior-capacity or settlement-currency evidence failed closed".into(),
            ));
        }
        if row.capacity_source_row_id != row.source_row_id {
            let prior = rows[..index]
                .iter()
                .find(|candidate| candidate.source_row_id == row.capacity_source_row_id)
                .ok_or_else(|| {
                    EngineRuntimeError::InvalidBundle(
                        "cash v2 prior-capacity source row is missing".into(),
                    )
                })?;
            if prior.available_ns > row.event_ns {
                return Err(EngineRuntimeError::InvalidBundle(
                    "cash v2 prior capacity was unavailable before its parent bar event".into(),
                ));
            }
        }
    }
    Ok(())
}

fn validate_v2_open_quotes(
    quotes: &[CashOpenQuoteRow],
    cash_rows: &[CashEvidenceRow],
    symbol: &str,
    execution_stream_id: &str,
    capability: &Value,
) -> Result<(), EngineRuntimeError> {
    if quotes.is_empty() {
        return Err(EngineRuntimeError::InvalidBundle(
            "cash v2 sealed open quote table has no rows for the requested instrument".into(),
        ));
    }
    let raw_price_source = capability
        .get("raw_price_source")
        .ok_or_else(|| unsupported_value("raw price source identity is missing"))?;
    let expected_source_identity = raw_price_source
        .get("source_identity")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let expected_price_field = raw_price_source
        .get("execution_price_field")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let scales = capability_scales(capability)?;
    if expected_source_identity.is_empty() || expected_price_field != "open" {
        return unsupported("cash v2 requires an explicit open-quote source identity");
    }
    for quote in quotes {
        if quote.quote_row_id.is_empty()
            || quote.execution_source_row_id.is_empty()
            || quote.stream_id != execution_stream_id
            || quote.symbol != symbol
            || quote.instrument_id != symbol
            || quote.session_label.is_empty()
            || quote.available_ns != quote.event_ns
            || quote.raw_price <= 0
            || quote.price_scale != scales.price_scale as i64
            || quote.price_increment != scales.price_increment
            || quote.price_increment <= 0
            || quote.raw_price % quote.price_increment != 0
            || quote.price_field != expected_price_field
            || quote.raw_price_source != expected_source_identity
            || quote.price_basis != "raw_tradable"
            || quote.corporate_action_status != "none"
        {
            return Err(EngineRuntimeError::InvalidBundle(
                "cash v2 open quote raw price, timing, or source identity failed closed".into(),
            ));
        }
        let (parent_index, parent) = cash_rows
            .iter()
            .enumerate()
            .find(|(_, row)| row.source_row_id == quote.execution_source_row_id)
            .ok_or_else(|| {
                EngineRuntimeError::InvalidBundle(
                    "cash v2 open quote has no exact sealed cash parent row".into(),
                )
            })?;
        if parent.stream_id != quote.stream_id
            || parent.symbol != quote.symbol
            || parent.instrument_id != quote.instrument_id
            || parent.session_label != quote.session_label
            || !valid_capacity_provenance(cash_rows, parent_index)
        {
            return Err(EngineRuntimeError::InvalidBundle(
                "cash v2 open quote parent or prior-capacity identity failed closed".into(),
            ));
        }
        if parent.capacity_source_row_id != parent.source_row_id {
            let prior = cash_rows
                .iter()
                .find(|row| row.source_row_id == parent.capacity_source_row_id)
                .ok_or_else(|| {
                    EngineRuntimeError::InvalidBundle(
                        "cash v2 quote parent prior-capacity row is missing".into(),
                    )
                })?;
            if parent.capacity_completed_ns >= quote.event_ns
                || prior.event_ns != parent.capacity_completed_ns
                || prior.available_ns > quote.event_ns
                || prior.stream_id != parent.stream_id
                || prior.symbol != parent.symbol
                || prior.instrument_id != parent.instrument_id
                || prior.capacity_source_identity != parent.capacity_source_identity
            {
                return Err(EngineRuntimeError::InvalidBundle(
                    "cash v2 quote parent prior capacity is not complete, available, and joined by identity at open".into(),
                ));
            }
        } else if parent_index != 0
            || parent.capacity != 0
            || parent.capacity_completed_ns != parent.event_ns
        {
            return Err(EngineRuntimeError::InvalidBundle(
                "cash v2 quote parent has an invalid zero-capacity warm-up sentinel".into(),
            ));
        }
    }
    Ok(())
}

fn validate_v2_destination_capacity(
    execution: &CashEvidenceRow,
    capacity_source: &CashEvidenceRow,
    quote: &CashOpenQuoteRow,
) -> Result<(), EngineRuntimeError> {
    if quote.execution_source_row_id != execution.source_row_id
        || execution.capacity_source_row_id == execution.source_row_id
        || execution.capacity <= 0
        || execution.capacity_completed_ns >= quote.event_ns
        || capacity_source.event_ns != execution.capacity_completed_ns
        || capacity_source.available_ns > quote.event_ns
        || (capacity_source.event_ns, capacity_source.sequence) >= (quote.event_ns, quote.sequence)
        || capacity_source.stream_id != execution.stream_id
        || capacity_source.symbol != execution.symbol
        || capacity_source.instrument_id != execution.instrument_id
        || capacity_source.capacity_source_identity != execution.capacity_source_identity
    {
        return Err(EngineRuntimeError::InvalidBundle(
            "cash v2 destination quote has no strictly prior capacity available by open".into(),
        ));
    }
    Ok(())
}

fn exact_target_weight(request: &EngineRequestV2) -> Result<i64, EngineRuntimeError> {
    // request.validate() has admitted only the explicit v3 long/flat contract.
    if request
        .strategy
        .decision_plan
        .signals
        .get("position_decision")
        .is_some()
    {
        return Ok(1);
    }
    let value = request
        .strategy
        .decision_plan
        .signals
        .get("target_weight")
        .ok_or_else(|| {
            unsupported_value("cash request requires an explicit signals.target_weight")
        })?;
    let number = value
        .as_number()
        .ok_or_else(|| unsupported_value("cash target_weight must be a JSON Number"))?;
    match number.to_string().as_str() {
        "0" | "0.0" => Ok(0),
        "1" | "1.0" => Ok(1),
        _ => unsupported("cash target_weight supports only exact JSON Number zero or one"),
    }
}

pub(super) fn capability_scales(value: &Value) -> Result<ScaleSpec, EngineRuntimeError> {
    let int = |key: &str| {
        value
            .get(key)
            .and_then(Value::as_i64)
            .ok_or_else(|| unsupported_value("cash scales and increments must be exact integers"))
    };
    let scale = ScaleSpec {
        money_scale: u32::try_from(int("money_scale")?)
            .map_err(|_| unsupported_value("invalid money scale"))?,
        price_scale: u32::try_from(int("price_scale")?)
            .map_err(|_| unsupported_value("invalid price scale"))?,
        quantity_scale: u32::try_from(int("quantity_scale")?)
            .map_err(|_| unsupported_value("invalid quantity scale"))?,
        money_increment: int("money_increment")?,
        price_increment: int("price_increment")?,
        quantity_increment: int("quantity_increment")?,
    };
    scale
        .validate()
        .map_err(|error| unsupported_value(&format!("invalid cash scale contract: {error}")))?;
    Ok(scale)
}

pub(super) fn capability_cost(value: &Value) -> Result<DeterministicExecutionCost, EngineRuntimeError> {
    let fee = value
        .get("fee_model")
        .ok_or_else(|| unsupported_value("cash fee model missing"))?;
    let slip = value
        .get("slippage_model")
        .ok_or_else(|| unsupported_value("cash slippage model missing"))?;
    let fixed_fee = fee
        .get("fixed_fee_atoms")
        .and_then(Value::as_str)
        .ok_or_else(|| unsupported_value("fixed fee atoms must be an integer string"))?
        .parse::<i64>()
        .map_err(|_| unsupported_value("invalid fixed fee atoms"))?;
    let notional_bps = fee
        .get("notional_bps")
        .and_then(Value::as_i64)
        .ok_or_else(|| unsupported_value("notional bps must be an exact integer"))?;
    let slippage_bps = slip
        .get("bps")
        .and_then(Value::as_i64)
        .ok_or_else(|| unsupported_value("slippage bps must be an exact integer"))?;
    Ok(DeterministicExecutionCost {
        fee: DeterministicFeeModel {
            fixed_fee,
            notional_bps,
        },
        slippage: DeterministicSlippageModel { bps: slippage_bps },
        max_fills_per_order: 1,
    })
}

fn validate_evidence(
    rows: &[CashEvidenceRow],
    symbol: &str,
    capability: &Value,
) -> Result<(), EngineRuntimeError> {
    let price = capability
        .get("raw_price_source")
        .ok_or_else(|| unsupported_value("raw price source identity is missing"))?;
    let capacity = capability
        .get("capacity_policy")
        .ok_or_else(|| unsupported_value("prior capacity policy is missing"))?;
    let currency = capability
        .get("settlement_currency_source")
        .ok_or_else(|| unsupported_value("settlement currency source identity is missing"))?;
    let expected_price_identity = price
        .get("source_identity")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let expected_price_field = price
        .get("execution_price_field")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let expected_currency_identity = currency
        .get("source_identity")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if expected_price_identity.is_empty()
        || expected_price_field != "open"
        || expected_currency_identity.is_empty()
    {
        return unsupported("cash source identities and next-open field must be explicit");
    }
    let scales = capability_scales(capability)?;
    for (index, row) in rows.iter().enumerate() {
        if row.source_row_id.is_empty()
            || row.stream_id.is_empty()
            || row.instrument_id != symbol
            || row.symbol != symbol
            || row.raw_price_source != expected_price_identity
            || row.currency_source_identity != expected_currency_identity
            || row.price_field != expected_price_field
            || row.price_basis != "raw_tradable"
            || row.corporate_action_status != "none"
            || row.price_scale != scales.price_scale as i64
            || row.price_increment != scales.price_increment
            || row.quantity_scale != scales.quantity_scale as i64
            || row.quantity_increment != scales.quantity_increment
            || row.money_scale != scales.money_scale as i64
            || row.money_increment != scales.money_increment
            || row.currency
                != capability
                    .get("base_currency")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
            || row.available_ns < row.event_ns
            || row.raw_price <= 0
            || row.capacity < 0
            || !valid_capacity_provenance(rows, index)
            || row.capacity_source_row_id.is_empty()
            || row.capacity_source_identity.is_empty()
        {
            return Err(EngineRuntimeError::InvalidBundle("cash evidence source identity, raw price, currency, scales, or prior capacity failed closed".into()));
        }
        if capacity.get("kind").and_then(Value::as_str) != Some("prior_completed_bar")
            || row.capacity_source_identity.is_empty()
        {
            return unsupported("only explicit prior completed capacity is supported");
        }
    }
    Ok(())
}

fn valid_capacity_provenance(rows: &[CashEvidenceRow], index: usize) -> bool {
    let Some(row) = rows.get(index) else {
        return false;
    };
    if row.capacity_source_row_id == row.source_row_id {
        return index == 0 && row.capacity == 0 && row.capacity_completed_ns == row.event_ns;
    }
    let Some(prior) = rows[..index]
        .iter()
        .find(|candidate| candidate.source_row_id == row.capacity_source_row_id)
    else {
        return false;
    };
    prior.event_ns < row.event_ns
        && prior.event_ns == row.capacity_completed_ns
        && prior.stream_id == row.stream_id
        && prior.symbol == row.symbol
        && prior.instrument_id == row.instrument_id
        && prior.capacity_source_identity == row.capacity_source_identity
}

#[cfg(test)]
mod tests {
    use super::{parse_utc_nanos, v3_legal_mark_row, valid_capacity_provenance, CashEvidenceRow, CashEvidenceLookup, cash_bar_key, cash_row_key};
    use crate::bar_aggregation::SourceBar;

    fn row(
        id: &str,
        event_ns: i64,
        capacity: i64,
        capacity_source_row_id: &str,
        capacity_completed_ns: i64,
        capacity_source_identity: &str,
    ) -> CashEvidenceRow {
        CashEvidenceRow {
            restored_share_units: false,
            source_row_id: id.into(),
            stream_id: "execution_1d".into(),
            symbol: "SNDK".into(),
            instrument_id: "SNDK".into(),
            session_label: String::new(),
            event_ns,
            available_ns: event_ns + 1,
            sequence: 1,
            raw_price: 1,
            open_price: 1,
            close_price: 1,
            evidence_v2: false,
            source_open_bits: None,
            source_close_bits: None,
            price_scale: 2,
            price_increment: 1,
            price_field: "open".into(),
            raw_price_source: "provider:fixture:SNDK:raw".into(),
            price_basis: "raw_tradable".into(),
            corporate_action_status: "none".into(),
            capacity,
            quantity_scale: 0,
            quantity_increment: 1,
            capacity_completed_ns,
            capacity_source_row_id: capacity_source_row_id.into(),
            capacity_source_identity: capacity_source_identity.into(),
            currency: "USD".into(),
            currency_source_identity: "resolver:fixture:SNDK:USD".into(),
            money_scale: 2,
            money_increment: 1,
        }
    }

    pub(super) fn mark_bar() -> SourceBar {
        SourceBar {
            stream_id: "execution_1d".into(),
            external_execution_sequence: 9,
            bar_open_timestamp: "2024-07-03T13:30:00Z".into(),
            event_timestamp: "2024-07-03T17:00:00Z".into(),
            available_timestamp: "2024-07-03T17:00:01Z".into(),
            session_label: "2024-07-03".into(),
            open: 120.0,
            high: 130.0,
            low: 110.0,
            close: 125.0,
            volume: 1_000.0,
        }
    }

    pub(super) fn mark_row(bar: &SourceBar) -> CashEvidenceRow {
        let mut mark = row(
            "close-row",
            parse_utc_nanos(&bar.event_timestamp).unwrap(),
            1,
            "prior-row",
            1,
            "volume-v1",
        );
        mark.stream_id = bar.stream_id.clone();
        mark.session_label = bar.session_label.clone();
        mark.event_ns = parse_utc_nanos(&bar.event_timestamp).unwrap();
        mark.available_ns = parse_utc_nanos(&bar.available_timestamp).unwrap();
        mark.sequence = bar.external_execution_sequence;
        mark.close_price = 12_500;
        mark.evidence_v2 = true;
        mark
    }

    #[test]
    fn indexed_mark_preserves_linear_identity_and_ambiguity() {
        let bar = mark_bar();
        let mark = mark_row(&bar);
        let mut invalid = mark.clone(); invalid.currency = "EUR".into();
        let cases = vec![vec![], vec![mark.clone()], vec![mark.clone(), invalid], vec![mark.clone(), mark.clone()]];
        for rows in cases {
            let lookup = CashEvidenceLookup::new(&rows);
            let linear = v3_legal_mark_row(&rows, &bar, "provider:fixture:SNDK:raw", "USD", "resolver:fixture:SNDK:USD");
            let indexed = lookup.legal_mark(&bar, "provider:fixture:SNDK:raw", "USD", "resolver:fixture:SNDK:USD");
            assert_eq!(linear.map(|r| &r.source_row_id), indexed.map(|r| &r.source_row_id));
        }
        let rows = vec![mark.clone()]; let lookup = CashEvidenceLookup::new(&rows);
        let mut variants = Vec::new();
        let mut b = bar.clone(); b.stream_id = "other".into(); variants.push(b);
        let mut b = bar.clone(); b.external_execution_sequence += 1; variants.push(b);
        let mut b = bar.clone(); b.event_timestamp = "bad".into(); variants.push(b);
        let mut b = bar.clone(); b.available_timestamp = "2024-07-03T17:00:02Z".into(); variants.push(b);
        let mut b = bar.clone(); b.close += 1.0; variants.push(b);
        for b in variants { assert!(lookup.legal_mark(&b, "provider:fixture:SNDK:raw", "USD", "resolver:fixture:SNDK:USD").is_none()); }
        assert!(lookup.legal_mark(&bar, "provider:fixture:SNDK:raw", "EUR", "resolver:fixture:SNDK:USD").is_none());
        assert_eq!(cash_bar_key(&bar), Some(cash_row_key(&mark)));
    }

    #[test]
    fn v3_close_mark_requires_exact_fresh_raw_source_and_availability() {
        let bar = mark_bar();
        let mark = mark_row(&bar);
        let is_found = |rows: &[CashEvidenceRow], bar: &SourceBar| {
            v3_legal_mark_row(
                rows,
                bar,
                "provider:fixture:SNDK:raw",
                "USD",
                "resolver:fixture:SNDK:USD",
            )
            .is_some()
        };
        assert!(is_found(std::slice::from_ref(&mark), &bar));
        assert!(!is_found(&[], &bar), "missing close mark fails closed");
        assert!(
            !is_found(&[mark.clone(), mark.clone()], &bar),
            "duplicate source row is ambiguous"
        );
        assert!(
            v3_legal_mark_row(
                std::slice::from_ref(&mark),
                &bar,
                "provider:other:SNDK:raw",
                "USD",
                "resolver:fixture:SNDK:USD",
            )
            .is_none(),
            "different provider identity fails closed"
        );
        let mut stale_bar = bar.clone();
        stale_bar.event_timestamp = "2024-07-02T17:00:00Z".into();
        assert!(
            !is_found(std::slice::from_ref(&mark), &stale_bar),
            "stale close cannot mark a later row"
        );
        let mut changed_close = bar;
        changed_close.close = 126.0;
        assert!(
            !is_found(&[mark], &changed_close),
            "close atoms must equal the sealed bar"
        );
    }

    #[test]
    fn permits_only_first_ordered_zero_self_capacity_sentinel() {
        let first = row("warmup", 10, 0, "warmup", 10, "volume-v1");
        assert!(valid_capacity_provenance(std::slice::from_ref(&first), 0));

        let next = row("next", 20, 0, "next", 20, "volume-v1");
        assert!(!valid_capacity_provenance(&[first.clone(), next], 1));

        let nonzero = row("bad-warmup", 10, 1, "bad-warmup", 10, "volume-v1");
        assert!(!valid_capacity_provenance(&[nonzero], 0));
    }

    #[test]
    fn binds_nonself_capacity_to_earlier_source_identity_and_event_time() {
        let prior = row("prior", 10, 0, "prior", 10, "volume-v1");
        let fill = row("fill", 20, 100, "prior", 10, "volume-v1");
        assert!(valid_capacity_provenance(&[prior.clone(), fill.clone()], 1));

        let missing = row("fill", 20, 100, "missing", 10, "volume-v1");
        assert!(!valid_capacity_provenance(&[prior.clone(), missing], 1));

        let wrong_time = row("fill", 20, 100, "prior", 11, "volume-v1");
        assert!(!valid_capacity_provenance(&[prior.clone(), wrong_time], 1));

        let wrong_identity = row("fill", 20, 100, "prior", 10, "volume-v2");
        assert!(!valid_capacity_provenance(&[prior, wrong_identity], 1));
    }
}

pub(super) fn matcher_context(
    identity: &ReducerIdentity,
    cash: i64,
    scales: &ScaleSpec,
    cost: &DeterministicExecutionCost,
) -> CanonicalContext {
    CanonicalContext {
        model_key: "execution_matcher.v230".into(),
        source_key: "prior_completed_capacity".into(),
        currency_key: identity.base_currency.clone(),
        cost_policy_key: format!(
            "fixed:{}:bps:{}:slippage:{}:maxfills:{}",
            cost.fee.fixed_fee, cost.fee.notional_bps, cost.slippage.bps, cost.max_fills_per_order
        ),
        reservation_policy_key: "own-order-reserve-plus-unreserved".into(),
        account_state_key: format!("{}:{}", identity.account_id, cash),
        scales_key: format!(
            "{}:{}:{}:{}:{}:{}",
            scales.money_scale,
            scales.price_scale,
            scales.quantity_scale,
            scales.money_increment,
            scales.price_increment,
            scales.quantity_increment
        ),
    }
}

/// The output policy and the private journal lifetime are independent.
/// Cash WFA's existing public full-artifact contract still uses the exact
/// same validated rows produced by this bounded in-memory journal.
pub(super) struct PrivateCashJournal {
    directory: Option<tempfile::TempDir>,
    scan: bool,
}
impl PrivateCashJournal {
    pub(super) fn open(request: &EngineRequestV2, materialization: ResultMaterializationV1)
        -> Result<(Self, CashEventSink), EngineRuntimeError>
    {
        let scan = materialization == ResultMaterializationV1::SummaryOnly
            || request.workflow.run_scope == crate::engine_request::RunScopeId::ValidationTrainWindow;
        let directory = if scan { None } else {
            Some(tempfile::tempdir().map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?)
        };
        let sink = match &directory {
            Some(directory) => CashEventSink::open(directory.path().join("cash_financial_events.sqlite3"), RetentionMode::Full),
            None => CashEventSink::open_scan(),
        }.map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
        sink.begin_run().map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
        Ok((Self { directory, scan }, sink))
    }

    pub(super) fn reader(&self, matcher: &ExecutionMatcher) -> Result<CashJournalReaderOwner, EngineRuntimeError> {
        matcher.commit_private_cash_run()
            .map_err(|error| EngineRuntimeError::Accounting(format!("cash journal commit: {error:?}")))?;
        if self.scan {
            let sink = matcher.private_cash_sink()
                .map_err(|error| EngineRuntimeError::Accounting(format!("cash scan journal: {error:?}")))?;
            Ok(CashJournalReaderOwner::Scan(sink))
        } else {
            let path = self.directory.as_ref().ok_or_else(|| EngineRuntimeError::Accounting("cash journal directory missing".into()))?
                .path().join("cash_financial_events.sqlite3");
            Ok(CashJournalReaderOwner::Durable(path))
        }
    }
}

pub(super) enum CashJournalReaderOwner {
    Durable(std::path::PathBuf),
    Scan(std::sync::Arc<std::sync::Mutex<CashEventSink>>),
}
impl CashJournalReaderOwner {
    pub(super) fn with_source<T>(&self,
        work: impl FnOnce(crate::cash_quantity::cash_event_sink::CashJournalSource<'_>) -> Result<T, EngineRuntimeError>
    ) -> Result<T, EngineRuntimeError> {
        use crate::cash_quantity::cash_event_sink::CashJournalSource;
        match self {
            Self::Durable(path) => work(CashJournalSource::Durable(path)),
            Self::Scan(sink) => {
                let guard = sink.lock().map_err(|_| EngineRuntimeError::Accounting("cash journal lock failed".into()))?;
                work(CashJournalSource::Scan(&guard))
            }
        }
    }
}

#[expect(clippy::large_enum_variant, reason = "Keep materialized and streamed route payloads owned by the existing transfer boundary")]
pub(super) enum RetainedCashArtifact {
    Full(crate::cash_financial_artifact_writer::CashArtifactManifest),
    Summary(Value),
}

#[expect(clippy::too_many_arguments, reason = "Keep pricing evidence, source identity and eligibility cutoffs explicit at this boundary")]
pub(super) fn publish_financial_artifact<'a>(
    run_root: &Path,
    journal: impl Into<crate::cash_quantity::cash_event_sink::CashJournalSource<'a>>,
    context: &CanonicalContext,
    run_id: &str,
    identity: &ReducerIdentity,
    manifest: &MarketDataBundleV3,
    request: &EngineRequestV2,
    materialization: ResultMaterializationV1,
) -> Result<(u64, String, RetainedCashArtifact), EngineRuntimeError> {
    let source = journal.into().open()
        .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    source.checkpoint().map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    // Recompute the committed sink digest in a bounded pass, then stream the same rows into the writer.
    let mut digest = CanonicalEventDigest::new(context)
        .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    let mut cursor = 0u64;
    let mut count = 0u64;
    loop {
        let page = source
            .stream_full(cursor, 1024)
            .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
        if page.is_empty() {
            break;
        }
        for row in &page {
            digest
                .append_event(&row.canonical_payload, &row.event_id)
                .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
            count = count.checked_add(1).ok_or_else(|| {
                EngineRuntimeError::Accounting("cash event count overflow".into())
            })?;
        }
        cursor = page.last().map(|row| row.cursor).unwrap_or(cursor);
    }
    let financial_digest = digest.finish();
    let window = request
        .workflow
        .window
        .as_ref()
        .map(|window| format!("{}:{}", window.start, window.end))
        .unwrap_or_else(|| "unwindowed".into());
    let mut writer = CashFinancialArtifactWriter::open_with_retention(
        WriterConfig {
            run_id: run_id.to_string(),
            candidate_id: identity.candidate_id.clone(),
            stage_root: run_root.join("stage"),
            final_root: run_root.join("published"),
            page_cap: 8192,
            byte_cap: 32 * 1024 * 1024,
            provenance: CashArtifactProvenance {
                model_key: "cash_quantity.v230".into(),
                input_key: manifest.seal.content_hash.clone(),
                window_key: window,
                seed_key: request.request_id.clone(),
                build_key: request.request_hash.clone(),
                account_scope: identity.account_id.clone(),
                cost_scope: if request.simulation.cost_model.is_some() {
                    "request_bound_liquidity_impact"
                } else {
                    "request_bound_fixed_bps_slippage"
                }.into(),
                reservation_scope: "single_candidate_prior_capacity_ioc".into(),
            },
            expected_financial_digest: financial_digest.clone(),
            expected_financial_count: count,
        },
        materialization == ResultMaterializationV1::SummaryOnly,
    )
    .map_err(|error| {
        EngineRuntimeError::Accounting(format!("cash financial writer open: {error:?}"))
    })?;
    cursor = 0;
    loop {
        let page = source
            .stream_full(cursor, 1024)
            .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
        if page.is_empty() {
            break;
        }
        let writer_page = page
            .iter()
            .map(|row| SinkFullEventRow {
                cursor: row.cursor,
                event_id: row.event_id.clone(),
                sequence_decimal: row.sequence_decimal.clone(),
                canonical_payload: row.canonical_payload.clone(),
            })
            .collect::<Vec<_>>();
        cursor =
            append_sink_full_page(&mut writer, &writer_page, cursor, context).map_err(|error| {
                EngineRuntimeError::Accounting(format!("cash Parquet append: {error:?}"))
            })?;
    }
    let artifact = if materialization == ResultMaterializationV1::SummaryOnly {
        RetainedCashArtifact::Summary(writer.finish_summary().map_err(|error| {
            EngineRuntimeError::Accounting(format!("cash Summary publish: {error:?}"))
        })?)
    } else {
        RetainedCashArtifact::Full(writer.finish().map_err(|error| {
            EngineRuntimeError::Accounting(format!("cash Parquet publish: {error:?}"))
        })?)
    };
    Ok((count, financial_digest, artifact))
}

fn string(batch: &RecordBatch, row: usize, name: &str) -> Result<String, String> {
    let values = batch
        .column_by_name(name)
        .ok_or_else(|| format!("missing {name}"))?
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| format!("invalid {name} type"))?;
    if values.is_null(row) {
        return Err(format!("null {name}"));
    }
    Ok(values.value(row).to_string())
}
fn int(batch: &RecordBatch, row: usize, name: &str) -> Result<i64, String> {
    let values = batch
        .column_by_name(name)
        .ok_or_else(|| format!("missing {name}"))?
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| format!("invalid {name} type"))?;
    if values.is_null(row) {
        return Err(format!("null {name}"));
    }
    Ok(values.value(row))
}
fn atom(batch: &RecordBatch, row: usize, name: &str) -> Result<i64, String> {
    string(batch, row, name)?
        .parse::<i64>()
        .map_err(|_| format!("invalid integer atom {name}"))
}
fn timestamp(batch: &RecordBatch, row: usize, name: &str) -> Result<i64, String> {
    let values = batch
        .column_by_name(name)
        .ok_or_else(|| format!("missing {name}"))?
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .ok_or_else(|| format!("invalid {name} type"))?;
    if values.is_null(row) {
        return Err(format!("null {name}"));
    }
    Ok(values.value(row))
}
pub(super) fn safe_component(value: &str) -> String {
    value
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
                ch
            } else {
                '_'
            }
        })
        .take(120)
        .collect()
}
fn unsupported<T>(message: &str) -> Result<T, EngineRuntimeError> {
    Err(unsupported_value(message))
}
fn unsupported_value(message: &str) -> EngineRuntimeError {
    EngineRuntimeError::UnsupportedProfile(message.to_string())
}


#[cfg(test)]
mod stock_admission_probe {
    use super::*;
    #[test]
    #[ignore = "requires an explicitly pinned saved request and sealed source; no account run"]
    fn stock_actions_sealed_request_admission_without_account() {
        let request_path=std::env::var("LO2CIN4BT_STOCK_ADMISSION_REQUEST").expect("bounded saved request required");
        let manifest_path=std::env::var("LO2CIN4BT_STOCK_ADMISSION_MANIFEST").expect("bounded sealed manifest required");
        let mut request:EngineRequestV2=serde_json::from_slice(&std::fs::read(request_path).unwrap()).unwrap();
        request.validate().unwrap();
        assert_eq!(exact_target_weight(&request).unwrap(),1);
        for value in [json!(0),json!(0.0),json!(1),json!(1.0)] {
            request.strategy.decision_plan.signals["target_weight"]=value.clone();
            assert_eq!(exact_target_weight(&request).unwrap(),if value.as_f64()==Some(0.0){0}else{1});
        }
        for value in [json!(0.5),json!(1.01),json!("1")] {
            request.strategy.decision_plan.signals["target_weight"]=value;
            assert!(exact_target_weight(&request).is_err());
        }
        request.strategy.decision_plan.signals["target_weight"]=json!(1.0);
        let manifest:MarketDataBundleV3=serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
        let root=Path::new(&manifest_path).parent().unwrap().to_string_lossy().to_string();
        let capability=request.simulation.cash_quantity_capability.as_ref().unwrap();
        capability_scales(capability).unwrap().validate().unwrap();capability_cost(capability).unwrap();
        assert!(crate::runtime_route::is_single_asset_signal_request(&request));
        let symbol=&request.data_requirements.symbols[0];
        let mut collector=CashEvidenceCollector{target_symbol:symbol.clone(),..Default::default()};
        replay_market_data_bundle_v3_with_consumer(MarketDataBundleV3ReplayInput{manifest:manifest.clone(),bundle_root:root.clone(),batch_rows:1024},&mut collector).unwrap();
        collector.rows.sort_by_key(|row|(row.event_ns,row.sequence));
        validate_v3_evidence(&collector.rows,symbol,capability,&manifest).unwrap();
        let stock=crate::market_data_kernel::read_stock_basis_rows(&Path::new(&root).join(&manifest.tables.stock_basis_action_evidence.as_ref().unwrap().path)).unwrap();
        let bundle=crate::runtime_market_data_view::RuntimeMarketDataBundle::from_v3(&request,&manifest,&root).unwrap();
        let prepared=prepare_runtime_streams(&request,&bundle).unwrap();
        assert_eq!(collector.rows.len(),4421);assert_eq!(stock.len(),4471);
        assert!(!prepared.decision_bars_by_symbol[symbol].is_empty());
        eprintln!("pure admission pass: request/scales/cost/target/source replay/raw basis/decision preparation; account not constructed");
    }
}
