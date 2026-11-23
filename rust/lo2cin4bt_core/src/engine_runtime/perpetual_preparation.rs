//! Bind original strategy blocks and the original sealed decoder to the common
//! perpetual clock. This prepares inputs, not a second financial engine or a
//! public execution service operation.
use super::*;
use crate::cash_execution_matcher::{
    AccountInputTimeline, EventKey, ExecutionMatcher, MatchingEvent, PerpetualPeriodFrame,
    PerpetualPeriodOutcome, PriorCompletedCapacity, ReferenceQuote, TargetWeightIntent,
    TimeInForce,
};
use crate::perpetual_account::Config;
use crate::perpetual_account_data::decimal_to_atoms;
mod direct;

/// Explicit preparation-only timing assumption. ExactNextBar preserves the
/// legacy request's offset; publication too late for that open is an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PerpetualOpenEligibility {
    ExactNextBar,
    FirstStrictlyLaterOpen,
}

/// Opaque prepared inputs. Callers cannot replace a validated quote, capacity,
/// target, window or bundle identity after preparation.
pub struct PreparedPerpetualPeriod {
    request_hash: String,
    sealed_bundle_hash: String,
    inputs: AccountInputTimeline,
    frames: Vec<PerpetualPeriodFrame>,
    terminal_ns: i64,
    hold_until_change: bool,
    terminal_decisions: usize,
    delayed_open_decisions: usize,
    open_eligibility: PerpetualOpenEligibility,
    valuation_cuts: Vec<PerpetualValuationCut>,
    display_timing: Value,
    typed_timeline: bool,
    expiry_targets: BTreeMap<String,TargetWeightIntent>,
}

#[derive(Clone)]
pub(crate) struct PerpetualValuationCut {
    pub session_label: String,
    pub source_row_id: String,
    pub available_ns: i64,
}

impl PreparedPerpetualPeriod {
    pub(crate) fn display_timing(&self) -> &Value { &self.display_timing }
    pub(crate) fn valuation_cuts(&self) -> &[PerpetualValuationCut] {
        &self.valuation_cuts
    }
    pub(crate) fn take_valuation_cuts(&mut self) -> Vec<PerpetualValuationCut> {
        std::mem::take(&mut self.valuation_cuts)
    }
    pub(crate) fn account_window_ns(&self) -> (i64, i64) {
        self.inputs.window_ns()
    }
    pub fn execution_frame_count(&self) -> usize {
        self.frames.len()
    }
    pub fn terminal_decision_count(&self) -> usize {
        self.terminal_decisions
    }
    /// Source publication at the nominal next open cannot cause an earlier fill.
    pub fn delayed_open_decision_count(&self) -> usize {
        self.delayed_open_decisions
    }
    pub fn open_eligibility(&self) -> PerpetualOpenEligibility {
        self.open_eligibility
    }
    pub fn sealed_bundle_hash(&self) -> &str {
        &self.sealed_bundle_hash
    }
    pub fn source_binding_hash(&self) -> &str {
        self.inputs.source_binding_hash()
    }

    pub(crate) fn bind_execution_context(
        &mut self,
        expected_base: &str,
        bound: &str,
    ) -> Result<(), EngineRuntimeError> {
        self.inputs
            .bind_execution_context(expected_base, bound)
            .map_err(|message| invalid(&message))
    }

    /// The caller owns a fresh, configured durable matcher. The common clock
    /// verifies its account/source binding before writing any account inputs.
    pub fn execute(
        mut self,
        matcher: &mut ExecutionMatcher,
    ) -> Result<PerpetualPeriodOutcome, EngineRuntimeError> {
        let outcome = if self.typed_timeline {
            matcher.execute_perpetual_timeline_period(&mut self.inputs,&self.frames,self.terminal_ns,&self.request_hash,self.hold_until_change,&self.expiry_targets)
        } else {
            matcher.execute_perpetual_position_period(&mut self.inputs,&self.frames,self.terminal_ns,&self.request_hash,self.hold_until_change)
        };
        outcome
            .map_err(|error| {
                EngineRuntimeError::Accounting(format!("sealed perpetual period: {error:?}"))
            })
    }
}

/// Strategy/source preparation only. The explicit Config supplies the account
/// model; a legacy request's cash/margin fields do not select an execution route.
/// Public CONFIG admission still requires the complete producer/index/validator
/// contract; the ordinary v3 cash/margin perpetual guard remains unchanged.
pub fn prepare_sealed_perpetual_period(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    config: Config,
) -> Result<PreparedPerpetualPeriod, EngineRuntimeError> {
    prepare_sealed_perpetual_period_with_policy(
        request,
        manifest,
        bundle_root,
        config,
        PerpetualOpenEligibility::ExactNextBar,
    )
}

pub fn prepare_sealed_perpetual_period_with_policy(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    config: Config,
    open_eligibility: PerpetualOpenEligibility,
) -> Result<PreparedPerpetualPeriod, EngineRuntimeError> {
    prepare_sealed_perpetual_period_with_policy_control(request,manifest,bundle_root,config,open_eligibility,None)
}

pub(crate) fn prepare_sealed_perpetual_period_with_policy_control(
    request:&EngineRequestV2,manifest:&MarketDataBundleV3,bundle_root:&str,config:Config,
    open_eligibility:PerpetualOpenEligibility,
    control:Option<crate::runtime_market_data_view::RuntimeReplayControl<'_>>,
)->Result<PreparedPerpetualPeriod,EngineRuntimeError> {
    request.validate().map_err(runtime_request_error)?;
    if let Some(raw) = request.simulation.perpetual_execution_spec.as_ref() {
        let bound = crate::perpetual_request_contract::decode(raw)?;
        if bound.account != config || bound.open_eligibility != open_eligibility {
            return Err(invalid("account or timing differs from canonical request"));
        }
    }
    let typed_timeline = request.simulation.fill_model["execution_model"] == "perpetual_ioc_bar_timeline.v2";
    if typed_timeline {super::perpetual_timeline::validate_timeline_actions(request)?;} else {validate_position_decision_next_open_actions(request)?;}
    let request_wallet = if request.simulation.perpetual_execution_spec.is_some() {
        request
            .simulation
            .account
            .starting_balance_atoms
            .as_deref()
            .and_then(|text| text.parse::<i64>().ok())
            .ok_or_else(|| invalid("canonical exact wallet is missing"))?
    } else {
        source_atoms(
            request.simulation.account.starting_balance,
            config.scales.money_scale,
            true,
        )?
    };
    if request.data_requirements.symbols != vec![config.identity.instrument.clone()]
        || config.identity.candidate_id != request.strategy.strategy_id
        || config.identity.strategy_id != request.strategy.strategy_id
        || request.simulation.account.base_currency != config.identity.base_currency
        || config.initial_wallet != request_wallet
    {
        return Err(invalid(
            "strategy and perpetual account identities/balance differ",
        ));
    }
    let (base, inputs) = RuntimeMarketDataBundle::from_v3_perpetual_preparation(
        request,
        manifest,
        bundle_root,
        config.clone(),
        control,
    )
    .map_err(|error| if control.is_some_and(|c|(c.canceled)()) {EngineRuntimeError::Canceled} else {EngineRuntimeError::InvalidBundle(error)})?;
    // Same source-domain feature materialization and stream graph used by the
    // existing runtime, including external fields and aggregation validation.
    let seed = evaluation_seed_context(request)?;
    let mut counts = RuntimeMarketDataOperationCounts::default();
    if let Some(control) = control {(control.phase_progress)("perpetual_source_domain_materialization", "started");}
    let mut bundle = base
        .materialize_source_domain_fields_with_counts(request, seed.as_ref(), &mut counts)
        .map_err(EngineRuntimeError::InvalidBundle)?;
    if let Some(control) = control {(control.phase_progress)("perpetual_source_domain_materialization", "completed");}
    if let Some(control) = control {(control.phase_progress)("perpetual_workflow_window_release", "started");}
    apply_workflow_history_window(request, &mut bundle)?;
    bundle.release_reference_source_frames();
    drop(base);
    if let Some(control) = control {(control.phase_progress)("perpetual_workflow_window_release", "completed");}
    if let Some(control) = control {(control.phase_progress)("perpetual_runtime_streams", "started");}
    if typed_timeline && request.strategy.stream_binding.decision_stream_id == bundle.execution_stream.stream_id {
        return direct::prepare(request, manifest, bundle, inputs, config, open_eligibility, control);
    }
    let prepared = prepare_runtime_streams(request, &bundle)?;
    if let Some(control) = control {(control.phase_progress)("perpetual_runtime_streams", "completed");}
    let asset = &config.identity.instrument;
    let decisions = prepared
        .decision_bars_by_symbol
        .get(asset)
        .ok_or_else(|| invalid("missing perpetual decision stream"))?;
    let execution = prepared
        .execution_bars_by_symbol
        .get(asset)
        .ok_or_else(|| invalid("missing perpetual execution stream"))?;
    let projection = signal_evaluation_projection(request, &prepared, asset)?;
    let closes = decisions.iter().map(|bar| bar.close).collect::<Vec<_>>();
    let mut fields = BTreeMap::from([
        (
            "open".into(),
            decisions.iter().map(|bar| bar.open).collect(),
        ),
        (
            "high".into(),
            decisions.iter().map(|bar| bar.high).collect(),
        ),
        ("low".into(), decisions.iter().map(|bar| bar.low).collect()),
        (
            "volume".into(),
            decisions.iter().map(|bar| bar.volume).collect(),
        ),
    ]);
    let computed = request
        .strategy
        .decision_plan
        .computed_fields
        .iter()
        .filter_map(|field| field.get("name").and_then(Value::as_str))
        .map(|name| name.trim().to_lowercase())
        .collect::<BTreeSet<_>>();
    let required = required_market_field_names(std::iter::once(request))
        .into_iter()
        .filter(|name| !fields.contains_key(name) && !computed.contains(name))
        .collect::<BTreeSet<_>>();
    if !required.is_empty() {
        if prepared.aggregated {
            return Err(invalid(
                "aggregated external feature projection requires explicit decision-domain fields",
            ));
        }
        fields.extend(feature_market_fields(
            &bundle,
            &read_bundle_table(&bundle, "close")?,
            required,
        )?);
    }
    let decision_dates = decisions.iter().map(|bar| bar.session_label.clone()).collect::<Vec<_>>();
    let dates = crate::computed_fields::DateView::Slice(&decision_dates);
    let sparse = if typed_timeline {super::perpetual_timeline::prepare_sparse_targets(request,&closes,&fields,&dates,projection.decision_start)?} else {Vec::new()};
    let series = if typed_timeline {PositionTargetSeries {candidate_id:request.strategy.strategy_id.clone(),targets:Vec::new(),hold_until_change:true,first_ready_index:None}} else {super::position_decision::prepare_position_target_series_with_dates(request, &closes, &fields, &dates, projection.decision_start)?};
    let mut display_timing = super::workflow_window::perpetual_display_timing(request, bundle.effective_scoring_context.as_ref())?;
    let first_ready = series.first_ready_index
        .and_then(|index| decisions.get(index))
        .map(|bar| bar.available_timestamp.clone());
    set_display_readiness(&mut display_timing, first_ready, if typed_timeline { "typed_timeline_readiness_not_retained" } else { "no_finite_position_decision_in_score_window" });
    let window = canonical_workflow_window(request)?;
    if let Some(window) = &window {
        if execution
            .last()
            .is_none_or(|bar| bar.session_label != window.end)
        {
            return Err(invalid(
                "account attachment must end at the scoring window, not future history",
            ));
        }
    }
    // Convert every quote/capacity in the selected history view before account
    // mutation, with explicit precision. No financial floating-point math.
    let rows = execution
        .iter()
        .map(|bar| {
            Ok(BoundBar {
                open_ns: parse_utc_nanos(&bar.bar_open_timestamp)
                    .map_err(|e| invalid(&e.to_string()))?,
                available_ns: parse_utc_nanos(&bar.available_timestamp)
                    .map_err(|e| invalid(&e.to_string()))?,
                sequence: bar.external_execution_sequence,
                open: source_atoms(bar.open, config.scales.price_scale, true)?,
                close: source_atoms(bar.close, config.scales.price_scale, true)?,
                capacity: source_atoms(bar.volume, config.scales.quantity_scale, false)?,
            })
        })
        .collect::<Result<Vec<_>, EngineRuntimeError>>()?;
    let first_scored = execution.iter().position(|bar| {
        window.as_ref().is_none_or(|window| {
            bar.session_label >= window.start && bar.session_label <= window.end
        })
    }).ok_or_else(|| invalid("empty scoring execution window"))?;
    if typed_timeline {
        return direct::finish(request,manifest,inputs,&config,open_eligibility,&rows,
            execution.iter().map(|bar|bar.session_label.as_str()),&sparse,first_scored,display_timing);
    }
    let start_ns = rows[first_scored].open_ns;
    let terminal_ns = rows.last().ok_or_else(|| invalid("empty execution window"))?.available_ns;
    let inputs = inputs.into_window(start_ns, terminal_ns).map_err(|error| invalid(&error))?;
    let mut references: Vec<_> = rows
        .iter()
        .enumerate()
        .map(|(i, row)| (row.available_ns, i))
        .collect();
    references.sort_unstable();
    let mut reference_cursor = 0;
    let mut available = BTreeMap::new();
    let expiry_targets = if typed_timeline {bind_expiry_targets(&sparse,&rows,&config,request)?} else {BTreeMap::new()};
    let mut frames = if typed_timeline {bind_sparse_frames(&sparse,&rows,&config,request,&manifest.seal.content_hash,&manifest.tables.execution_rows.logical_rows_hash,start_ns,terminal_ns)?} else {Vec::new()};
    let mut terminal_decisions = 0;
    let mut delayed_open_decisions = 0;
    for (i, decision) in decisions.iter().enumerate() {
        if typed_timeline {break;}
        if window.as_ref().is_some_and(|window| {
            decision.session_label < window.start || decision.session_label > window.end
        }) {
            continue;
        }
        let submit =
            parse_utc_nanos(&decision.available_timestamp).map_err(|e| invalid(&e.to_string()))?;
        let Some(nominal_next) = decision.next_execution_index else {
            terminal_decisions += 1;
            continue; // Preserve the terminal decision; never fabricate a fill.
        };
        if open_eligibility == PerpetualOpenEligibility::ExactNextBar
            && rows
                .get(nominal_next)
                .is_none_or(|row| row.open_ns <= submit)
        {
            return Err(invalid("exact next bar open is not later than source availability; an explicit later-open policy is required"));
        }
        let Some(next) = first_eligible_open(&rows, nominal_next, submit, terminal_ns) else {
            terminal_decisions += 1;
            continue;
        };
        if next != nominal_next {
            delayed_open_decisions += 1;
        }
        let destination = rows
            .get(next)
            .ok_or_else(|| invalid("destination execution row is missing"))?;
        if submit < start_ns || submit >= destination.open_ns || destination.open_ns >= terminal_ns
        {
            return Err(invalid(
                "decision must precede a next open inside the account period",
            ));
        }
        // Availability-sorted cursor plus original source sequence avoids a
        // quadratic history scan and cannot select a future reference quote.
        while let Some((time, index)) = references.get(reference_cursor) {
            if *time > submit {
                break;
            }
            available.insert(rows[*index].sequence, *index);
            reference_cursor += 1;
        }
        let reference_index = available
            .range(..=decision.source_execution_sequence)
            .next_back()
            .map(|(_, index)| *index)
            .ok_or_else(|| invalid("decision has no already-available completed reference bar"))?;
        let reference = &rows[reference_index];
        // Capacity comes from the completed reference already known when the
        // order was submitted, never from the destination bar's future volume.
        let capacity = reference;
        if capacity.available_ns >= destination.open_ns || capacity.capacity <= 0 {
            return Err(invalid(
                "prior capacity is unavailable or zero at the next open",
            ));
        }
        let key = EventKey {
            effective_time: destination.open_ns,
            sequence: destination.sequence,
        };
        let submitted = EventKey {
            effective_time: submit,
            sequence: decision.source_execution_sequence,
        };
        let target = series.targets[i].as_ref().map(|weight| TargetWeightIntent {
            intent_id: format!("{}::decision::{i}", request.request_hash),
            target: weight.clone(),
            submitted_at: submitted.clone(),
            activation: key.clone(),
            reference: ReferenceQuote {
                price: reference.close,
                available_at: EventKey {
                    effective_time: reference.available_ns,
                    sequence: reference.sequence,
                },
                identity: config.identity.clone(),
            },
            time_in_force: TimeInForce::IocMarket,
        });
        frames.push(PerpetualPeriodFrame {
            decision_at: submitted,
            target,
            execution: MatchingEvent {
                event_id: format!(
                    "{}::open::{}",
                    manifest.seal.content_hash, destination.sequence
                ),
                key,
                raw_price: destination.open,
                capacity: Some(PriorCompletedCapacity {
                    quantity: capacity.capacity,
                    completed_at: EventKey {
                        effective_time: capacity.available_ns,
                        sequence: capacity.sequence,
                    },
                    source_id: format!(
                        "{}::execution::{}",
                        manifest.tables.execution_rows.logical_rows_hash, capacity.sequence
                    ),
                    identity: config.identity.clone(),
                }),
                identity: config.identity.clone(),
            },
        });
    }
    Ok(PreparedPerpetualPeriod {
        request_hash: request.request_hash.clone(),
        sealed_bundle_hash: manifest.seal.content_hash.clone(),
        inputs,
        frames,
        terminal_ns,
        hold_until_change: series.hold_until_change,
        terminal_decisions,
        delayed_open_decisions,
        open_eligibility,
        display_timing,
        typed_timeline,
        expiry_targets,
        valuation_cuts: execution
            .iter()
            .enumerate()
            .filter_map(|(index, bar)| {
                let label_in_window = window.as_ref().is_none_or(|window| {
                    bar.session_label >= window.start && bar.session_label <= window.end
                });
                let available_ns = rows[index].available_ns;
                (label_in_window && available_ns > start_ns && available_ns <= terminal_ns).then(
                    || PerpetualValuationCut {
                        session_label: bar.session_label.clone(),
                        source_row_id: format!(
                            "{}::execution::{}",
                            manifest.tables.execution_rows.logical_rows_hash, rows[index].sequence
                        ),
                        available_ns,
                    },
                )
            })
            .collect(),
    })
}

struct BoundBar {
    open_ns: i64,
    available_ns: i64,
    sequence: u64,
    open: i64,
    close: i64,
    capacity: i64,
}

fn first_eligible_open(
    rows: &[BoundBar],
    nominal_next: usize,
    submit: i64,
    terminal: i64,
) -> Option<usize> {
    let next = nominal_next.max(rows.partition_point(|row| row.open_ns <= submit));
    rows.get(next)
        .filter(|row| row.open_ns < terminal)
        .map(|_| next)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bars() -> Vec<BoundBar> {
        [10, 20, 30]
            .into_iter()
            .enumerate()
            .map(|(i, time)| BoundBar {
                open_ns: time,
                available_ns: time + 10,
                sequence: i as u64,
                open: 100,
                close: 100,
                capacity: 1,
            })
            .collect()
    }

    #[test]
    fn publication_at_nominal_open_selects_strictly_later_source_open() {
        assert_eq!(first_eligible_open(&bars(), 1, 20, 40), Some(2));
    }

    #[test]
    fn publication_before_nominal_open_preserves_original_open() {
        assert_eq!(first_eligible_open(&bars(), 1, 19, 40), Some(1));
    }

    #[test]
    fn no_later_source_open_never_invents_terminal_fill() {
        assert_eq!(first_eligible_open(&bars(), 2, 30, 40), None);
        assert_eq!(first_eligible_open(&bars(), 1, 20, 30), None);
    }

    #[test]
    fn timing_readiness_preserves_position_evidence_and_direct_null_reason() {
        let mut direct = serde_json::json!({"effective_score_start":"2025-01-01","effective_score_end":"2025-12-31"});
        set_display_readiness(&mut direct, None, "direct_timeline_readiness_not_retained");
        assert!(direct["first_ready_timestamp"].is_null());
        assert_eq!(direct["first_ready_reason"], "direct_timeline_readiness_not_retained");
        assert_eq!(direct["first_ready_scope"], "formal_score_window");
        assert!(direct["first_ready_source"].is_null());
        let mut position = direct.clone();
        set_display_readiness(&mut position, Some("2025-02-21T00:00:00Z".into()), "no_finite_position_decision_in_score_window");
        assert_eq!(position["first_ready_timestamp"], "2025-02-21T00:00:00Z");
        assert_eq!(position["first_ready_source"], "position_decision_finite_value");
        assert!(position["first_ready_reason"].is_null());
        let mut legacy = serde_json::json!({});
        set_display_readiness(&mut legacy, Some("2025-02-21T00:00:00Z".into()), "unused");
        assert!(legacy["first_ready_timestamp"].is_null());
        assert_eq!(legacy["first_ready_reason"], "formal_evaluation_policy_not_provided");
    }
}

fn invalid(message: &str) -> EngineRuntimeError {
    EngineRuntimeError::InvalidBundle(format!("perpetual source binding: {message}"))
}

fn set_display_readiness(timing: &mut Value, ready: Option<String>, missing_reason: &str) {
    if timing["effective_score_start"].as_str().is_none() || timing["effective_score_end"].as_str().is_none() {
        timing["first_ready_scope"] = Value::String("unavailable".into());
        timing["first_ready_timestamp"] = Value::Null;
        timing["first_ready_source"] = Value::Null;
        timing["first_ready_reason"] = Value::String("formal_evaluation_policy_not_provided".into());
        return;
    }
    timing["first_ready_scope"] = Value::String("formal_score_window".into());
    timing["first_ready_reason"] = if ready.is_some() { Value::Null } else { Value::String(missing_reason.into()) };
    timing["first_ready_source"] = if ready.is_some() { Value::String("position_decision_finite_value".into()) } else { Value::Null };
    timing["first_ready_timestamp"] = ready.map(Value::String).unwrap_or(Value::Null);
}

fn source_atoms(value: f64, scale: u32, positive: bool) -> Result<i64, EngineRuntimeError> {
    if !value.is_finite() || value < 0.0 || (positive && value == 0.0) {
        return Err(invalid(
            "source value must be finite with the declared sign",
        ));
    }
    decimal_to_atoms(&value.to_string(), scale, positive).map_err(|error| invalid(&error))
}

fn bind_sparse_frames(targets:&[super::perpetual_timeline::SparseTarget],rows:&[BoundBar],config:&Config,request:&EngineRequestV2,content_hash:&str,execution_hash:&str,start:i64,terminal:i64)->Result<Vec<PerpetualPeriodFrame>,EngineRuntimeError> {
    use super::perpetual_timeline::ExecutionPhase;
    let mut frames=Vec::with_capacity(targets.len());
    for target in targets {
        let row=&rows[target.execution_row];
        if row.open_ns<start || row.available_ns>terminal {continue;}
        let prior_index=target.execution_row.checked_sub(1).ok_or_else(||invalid("timeline needs completed reference history"))?;
        let prior=&rows[if target.phase==ExecutionPhase::Close {target.source_row} else {prior_index}];
        // Exact adjacent minute. Missing bars must not silently become later opens.
        if row.open_ns.checked_sub(rows[prior_index].open_ns)!=Some(60_000_000_000) || prior.available_ns>row.open_ns || prior.capacity<=0 {return Err(invalid("timeline missing adjacent minute or completed capacity"));}
        let phase=match target.phase {ExecutionPhase::Open=>"open",ExecutionPhase::Close=>"close"};
        let activation=EventKey {effective_time:if target.phase==ExecutionPhase::Open {row.open_ns}else{row.available_ns},sequence:row.sequence.checked_mul(2).and_then(|x|x.checked_add(u64::from(target.phase==ExecutionPhase::Close))).ok_or_else(||invalid("timeline sequence overflow"))?};
        // Known timer expiry activates after the open fill, using the earlier
        // completed quote/capacity. No destination-close volume is submitted.
        let submitted=EventKey {effective_time:if target.phase==ExecutionPhase::Open {prior.available_ns}else{row.open_ns.checked_add(1).ok_or_else(||invalid("clock overflow"))?},sequence:prior.sequence*2+1};
        if submitted>=activation {return Err(invalid("timeline source clock does not precede phase"));}
        let reference_key=EventKey {effective_time:prior.available_ns,sequence:prior.sequence*2+1};
        let intent=TargetWeightIntent {intent_id:format!("{}::timeline::{phase}::{}::parent::{}",request.request_hash,target.execution_row,target.source_row),target:target.target.clone(),submitted_at:submitted.clone(),activation:activation.clone(),reference:ReferenceQuote {price:prior.close,available_at:reference_key.clone(),identity:config.identity.clone()},time_in_force:TimeInForce::IocMarket};
        frames.push(PerpetualPeriodFrame {decision_at:submitted,target:Some(intent),execution:MatchingEvent {event_id:format!("{}::{phase}::{}::parent::{}",content_hash,row.sequence,target.source_row),key:activation,raw_price:if target.phase==ExecutionPhase::Open {row.open}else{row.close},capacity:Some(PriorCompletedCapacity {quantity:prior.capacity,completed_at:reference_key,source_id:format!("{}::execution::{}",execution_hash,prior.sequence),identity:config.identity.clone()}),identity:config.identity.clone()}});
    }
    Ok(frames)
}

fn bind_expiry_targets(targets:&[super::perpetual_timeline::SparseTarget],rows:&[BoundBar],config:&Config,request:&EngineRequestV2)->Result<BTreeMap<String,TargetWeightIntent>,EngineRuntimeError> {
 let mut plans=BTreeMap::new();
 for t in targets {
  let Some(expiry)=t.schedule_expiry.filter(|i|*i<rows.len()) else {continue;};
  let entry=&rows[t.execution_row];let source=&rows[t.source_row];let exit=&rows[expiry];
  let id=format!("{}::timeline::open::{}::parent::{}",request.request_hash,t.execution_row,t.source_row);
  plans.insert(id.clone(),TargetWeightIntent {intent_id:format!("{id}::expiry::{expiry}"),target:crate::cash_execution_matcher::ExactWeight{numerator:0,denominator:1},submitted_at:EventKey{effective_time:entry.open_ns.checked_add(1).ok_or_else(||invalid("expiry clock overflow"))?,sequence:entry.sequence*2},activation:EventKey{effective_time:exit.available_ns,sequence:exit.sequence*2+1},reference:ReferenceQuote{price:source.close,available_at:EventKey{effective_time:source.available_ns,sequence:source.sequence*2+1},identity:config.identity.clone()},time_in_force:TimeInForce::IocMarket});
 }
 Ok(plans)
}

#[cfg(test)]
mod r3_account_tests {
 use super::*;
 use crate::perpetual_account_data::{AccountInputPack,MarkBar,FundingEvent,write_artifact};
 use crate::perpetual_account::SameTimestampPolicy;
 use crate::cash_quantity::{ReducerIdentity,ScaleSpec};
 use crate::cash_execution_matcher::DeterministicExecutionCost;
 fn config()->Config {Config {identity:ReducerIdentity{execution_id:"fixture".into(),candidate_id:"candidate".into(),account_id:"wallet".into(),strategy_id:"blocks".into(),base_currency:"USDT".into(),instrument:"ANYUSDT".into()},scales:ScaleSpec{money_scale:2,price_scale:2,quantity_scale:0,money_increment:1,price_increment:1,quantity_increment:1},initial_wallet:100000,initial_margin_bps:1000,maintenance_margin_bps:500,terms_policy:"fixture-only".into(),max_mark_age_ns:70_000_000_000,same_timestamp:SameTimestampPolicy::FundingBeforeFill,max_events:1000}}
 fn pack()->AccountInputPack {AccountInputPack{schema_version:"perpetual_account_inputs.v1".into(),provider_id:"binance".into(),market_type:"usdt_perpetual".into(),symbols:vec!["ANYUSDT".into()],start_ms:0,end_exclusive_ms:1_500_000,mark_interval:"1m".into(),retrieved_at_ms:1_500_001,strategy_access:"forbidden".into(),funding_time_policy:"exchange_settlement_time".into(),mark_time_policy:"bar_end_proxy".into(),publication_time_evidence:"not_provided_by_historical_api".into(),source_response_hash:"b".repeat(64),funding:vec![FundingEvent{symbol:"ANYUSDT".into(),funding_time_ms:120000,rate:"0.01".into(),settlement_mark:"100".into(),rate_type:None,mark_source:None}],marks:(0..25).map(|i|MarkBar{symbol:"ANYUSDT".into(),open_time_ms:i*60000,close_time_ms:(i+1)*60000-1,available_at_proxy_ms:(i+1)*60000,open:"100".into(),high:"100".into(),low:"100".into(),close:"100".into()}).collect()}}
 #[test] fn r3_common_native_timeline_composite() {
  let fixture:Value=serde_json::from_str(include_str!("../../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json")).unwrap();
  let request:EngineRequestV2=serde_json::from_value(fixture["requests"][0].clone()).unwrap();
  let cfg=config();let root=tempfile::tempdir().unwrap();let desc=write_artifact(root.path(),&pack()).unwrap();let hash="a".repeat(64);
  let mut manifest:MarketDataBundleV3=serde_json::from_str(include_str!("../../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json")).unwrap();
  manifest.seal.content_hash=hash.clone();manifest.tables.execution_rows.logical_rows_hash=hash.clone();
  let rows:Vec<_>=(0..25).map(|i|BoundBar{open_ns:i*60_000_000_000,available_ns:(i+1)*60_000_000_000,sequence:i as u64,open:10000,close:10000,capacity:2}).collect();
  let open_text=(0..25).map(|i|format!("1970-01-01T00:{i:02}:00Z")).collect::<Vec<_>>();
  let available_text=(1..26).map(|i|format!("1970-01-01T00:{i:02}:00Z")).collect::<Vec<_>>();
  let open_clock=Series::new("open".into(),open_text);let available_clock=Series::new("available".into(),available_text);
  let compact=direct::compact_rows(open_clock.str().unwrap(),available_clock.str().unwrap(),&(0..25).collect::<Vec<_>>(),&[100.0;25],&[100.0;25],&[2.0;25],&cfg).unwrap();
  for (left,right) in rows.iter().zip(&compact) {assert_eq!((left.open_ns,left.available_ns,left.sequence,left.open,left.close,left.capacity),(right.open_ns,right.available_ns,right.sequence,right.open,right.close,right.capacity));}
  for hold in [1,20] {
   let mut signals=vec![false;25];signals[0]=true;if hold==20 {signals[1]=true;signals[21]=true;}
   let sparse=super::super::perpetual_timeline::sparse_targets(&signals,None,Some(hold),0).unwrap();
   let frames=bind_sparse_frames(&sparse,&rows,&cfg,&request,&hash,&hash,0,1_500_000_000_000).unwrap();
   let compact_frames=bind_sparse_frames(&sparse,&compact,&cfg,&request,&hash,&hash,0,1_500_000_000_000).unwrap();
   assert_eq!(frames,compact_frames);
   let timing=serde_json::json!({"first_ready_timestamp":null,"first_ready_scope":"formal_score_window"});
   let prepare_period=|bars:&[BoundBar]|direct::finish(&request,&manifest,
       AccountInputTimeline::load(root.path(),&desc,&["ANYUSDT".into()],cfg.clone(),&hash).unwrap(),
       &cfg,PerpetualOpenEligibility::ExactNextBar,bars,std::iter::repeat_n("1970-01-01",25),&sparse,0,timing.clone()).unwrap();
   let mut owned_period=prepare_period(&rows);let compact_period=prepare_period(&compact);
   assert_eq!(owned_period.frames,compact_period.frames);assert_eq!(owned_period.expiry_targets,compact_period.expiry_targets);
   assert_eq!(owned_period.display_timing,compact_period.display_timing);assert_eq!(owned_period.account_window_ns(),compact_period.account_window_ns());
   assert_eq!((owned_period.terminal_decisions,owned_period.delayed_open_decisions,owned_period.hold_until_change),(compact_period.terminal_decisions,compact_period.delayed_open_decisions,compact_period.hold_until_change));
   let cuts=|period:&PreparedPerpetualPeriod|period.valuation_cuts.iter().map(|cut|(cut.session_label.clone(),cut.source_row_id.clone(),cut.available_ns)).collect::<Vec<_>>();
   assert_eq!(cuts(&owned_period),cuts(&compact_period));assert_eq!(compact_period.valuation_cuts.len(),25);
   assert_eq!(compact_period.valuation_cuts[0].source_row_id,format!("{hash}::execution::0"));assert_eq!(compact_period.valuation_cuts[24].available_ns,1_500_000_000_000);
   let original_pointer=owned_period.valuation_cuts.as_ptr();
   let transferred=owned_period.take_valuation_cuts();
   assert!(owned_period.valuation_cuts.is_empty());assert_eq!(transferred.as_ptr(),original_pointer);
   assert_eq!(transferred.iter().map(|cut|(&cut.session_label,&cut.source_row_id,cut.available_ns)).collect::<Vec<_>>(),compact_period.valuation_cuts.iter().map(|cut|(&cut.session_label,&cut.source_row_id,cut.available_ns)).collect::<Vec<_>>());
   let mut compact_matcher=ExecutionMatcher::create_perpetual_journal(&root.path().join(format!("compact-{hold}.sqlite3")),cfg.clone(),DeterministicExecutionCost::zero(),compact_period.source_binding_hash()).unwrap();
   let compact_outcome=compact_period.execute(&mut compact_matcher).unwrap();
   let expiry=bind_expiry_targets(&sparse,&rows,&cfg,&request).unwrap();
   let mut inputs=AccountInputTimeline::load(root.path(),&desc,&["ANYUSDT".into()],cfg.clone(),&hash).unwrap();
   let journal=root.path().join(format!("hold-{hold}.sqlite3"));
   let mut matcher=ExecutionMatcher::create_perpetual_journal(&journal,cfg.clone(),DeterministicExecutionCost::zero(),inputs.source_binding_hash()).unwrap();
   let outcome=matcher.execute_perpetual_timeline_period(&mut inputs,&frames,1_500_000_000_000,&request.request_hash,true,&expiry).unwrap();
   assert_eq!(serde_json::to_value(&outcome.receipt).unwrap(),serde_json::to_value(&compact_outcome.receipt).unwrap());
   let fills:Vec<_>=outcome.activations.iter().flat_map(|a|a.fills.iter()).collect();
   if hold==1 {assert_eq!(fills.len(),2);assert_eq!(frames[0].execution.key.effective_time,60_000_000_000);assert_eq!(frames[1].execution.key.effective_time,120_000_000_000);assert_eq!(matcher.perpetual_snapshot().unwrap().account.quantity,0);}
   else {assert_eq!(fills.len(),3);assert!(outcome.held_same_target[1]);assert!(outcome.activations[1].fills.is_empty());assert_eq!(matcher.perpetual_snapshot().unwrap().account.quantity,2);}
   // Actual partial entry (capacity2 vs target10), exact reduce-only close.
   assert_eq!(fills[0].quantity,2);assert_eq!(fills[1].quantity,2);
   let mut commands=Vec::new();crate::cash_execution_matcher::visit_bound_perpetual_rows(&journal,&cfg,&DeterministicExecutionCost::zero(),&outcome.receipt.source_binding_sha256,&outcome.receipt.journal_head,&mut |row|{if row.kind=="activate" && row.payload.pointer("/command/execution_phase").and_then(Value::as_str)==Some("close") {assert!(row.fills.iter().all(|f|f.get("execution_phase").and_then(Value::as_str)==Some("close")));}
    commands.push((row.kind,row.payload));Ok(())}).unwrap();
   assert_eq!(matcher.perpetual_snapshot().unwrap().account.funding_net,-200);
   crate::cash_execution_matcher::validate_perpetual_result_receipt(&journal,cfg.clone(),DeterministicExecutionCost::zero(),&outcome.receipt.source_binding_sha256,&request.request_hash,&outcome.receipt).unwrap();
   if hold==20 {assert!(commands.iter().any(|(kind,v)|kind=="cancel_ack" && v.to_string().contains("reset-cancel-ack")));}
   assert!(commands.iter().any(|(kind,_)|kind=="funding"));
  }
  let mut stale_cfg=cfg.clone();stale_cfg.max_mark_age_ns=1;
  let mut stale_inputs=AccountInputTimeline::load(root.path(),&desc,&["ANYUSDT".into()],stale_cfg.clone(),&hash).unwrap();
  let mut stale=ExecutionMatcher::create_perpetual_verification_journal(stale_cfg.clone(),DeterministicExecutionCost::zero(),stale_inputs.source_binding_hash()).unwrap();
  let target=TargetWeightIntent{intent_id:"stale".into(),target:crate::cash_execution_matcher::ExactWeight{numerator:1,denominator:1},submitted_at:EventKey{effective_time:60_000_001_000,sequence:3},activation:EventKey{effective_time:120_000_000_000,sequence:4},reference:ReferenceQuote{price:10000,available_at:EventKey{effective_time:60_000_000_000,sequence:1},identity:stale_cfg.identity.clone()},time_in_force:TimeInForce::IocMarket};
  assert!(stale.admit_perpetual_target_weight(&mut stale_inputs,target).is_err());
 }

 #[test] fn r3_funding_mark_source_and_initial_flat_composite() {
  use crate::perpetual_account_data::{resolve_funding_marks,FundingMarkSource};
  let mut source=pack();
  let initial=FundingEvent {symbol:"ANYUSDT".into(),funding_time_ms:0,rate:"-0.00012359".into(),settlement_mark:String::new(),rate_type:None,mark_source:None};
  source.funding=vec![initial.clone(),FundingEvent {funding_time_ms:120000,rate:"0.01".into(),..initial.clone()},FundingEvent {funding_time_ms:180000,rate:"0.01".into(),settlement_mark:"101".into(),..initial.clone()}];
  resolve_funding_marks(&mut source).unwrap();
  assert!(matches!(source.funding[0].mark_source,Some(FundingMarkSource::InitialFlatSkip {..})));
  assert!(matches!(source.funding[1].mark_source,Some(FundingMarkSource::CompletedMarkBarCloseProxy {ref mark_bar,..}) if mark_bar.available_at_proxy_ms==120000));
  assert_eq!(source.funding[2].settlement_mark,"101");assert!(source.funding[2].mark_source.is_none());
  let mut no_prior=source.clone();no_prior.funding=vec![FundingEvent {funding_time_ms:59999,..initial.clone()}];assert!(resolve_funding_marks(&mut no_prior).is_err());
  let mut stale=source.clone();stale.funding=vec![FundingEvent {funding_time_ms:5_200_000,..initial.clone()}];assert!(resolve_funding_marks(&mut stale).is_err());
  let mut invalid=source.clone();invalid.funding[0].settlement_mark="NaN".into();assert!(resolve_funding_marks(&mut invalid).is_err());
  let cfg=config();let root=tempfile::tempdir().unwrap();let desc=write_artifact(root.path(),&source).unwrap();let hash="a".repeat(64);
  let mut tampered=source.clone();if let Some(FundingMarkSource::CompletedMarkBarCloseProxy {mark_bar,..})=&mut tampered.funding[1].mark_source {mark_bar.available_at_proxy_ms+=1;}assert!(write_artifact(root.path().join("bad").as_path(),&tampered).is_err());
  let mut inputs=AccountInputTimeline::load(root.path(),&desc,&["ANYUSDT".into()],cfg.clone(),&hash).unwrap();
  let fixture:Value=serde_json::from_str(include_str!("../../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json")).unwrap();let request:EngineRequestV2=serde_json::from_value(fixture["requests"][0].clone()).unwrap();
  let rows:Vec<_>=(0..25).map(|i|BoundBar{open_ns:i*60_000_000_000,available_ns:(i+1)*60_000_000_000,sequence:i as u64,open:10000,close:10000,capacity:2}).collect();let mut signals=vec![false;25];signals[0]=true;
  let sparse=super::super::perpetual_timeline::sparse_targets(&signals,None,Some(30),0).unwrap();let frames=bind_sparse_frames(&sparse,&rows,&cfg,&request,&hash,&hash,0,1_500_000_000_000).unwrap();let expiry=bind_expiry_targets(&sparse,&rows,&cfg,&request).unwrap();
  let journal=root.path().join("source.sqlite3");let mut matcher=ExecutionMatcher::create_perpetual_journal(&journal,cfg.clone(),DeterministicExecutionCost::zero(),inputs.source_binding_hash()).unwrap();
  let outcome=matcher.execute_perpetual_timeline_period(&mut inputs,&frames,1_500_000_000_000,&request.request_hash,true,&expiry).unwrap();assert_eq!(matcher.perpetual_snapshot().unwrap().account.funding_net,-402);assert_eq!(outcome.processed_account_inputs,source.marks.len()+source.funding.len());
  let mut skip_count=0;let mut proxy_count=0;crate::cash_execution_matcher::visit_bound_perpetual_rows(&journal,&cfg,&DeterministicExecutionCost::zero(),&outcome.receipt.source_binding_sha256,&outcome.receipt.journal_head,&mut |row| {if row.kind=="funding_source_skip" {skip_count+=1;assert_eq!(row.snapshot.account.quantity,0);assert_eq!(row.snapshot.account.funding_net,0);assert!(row.payload.to_string().contains("initial_flat_skip"));}if row.payload.to_string().contains("completed_mark_bar_close_proxy") {proxy_count+=1;}Ok(())}).unwrap();assert_eq!(skip_count,1);assert_eq!(proxy_count,1);
  crate::cash_execution_matcher::validate_perpetual_result_receipt(&journal,cfg.clone(),DeterministicExecutionCost::zero(),&outcome.receipt.source_binding_sha256,&request.request_hash,&outcome.receipt).unwrap();
  let before=matcher.perpetual_snapshot().unwrap();assert_eq!(before.account.quantity,2);
  // The same committed source command is an idempotent retry, never a new charge.
  matcher.record_initial_funding_skip(source.funding[0].clone(),EventKey {effective_time:0,sequence:1}).unwrap();assert_eq!(matcher.perpetual_snapshot().unwrap(),before);
  let mut held_source=source.clone();held_source.funding.remove(0);let held_root=tempfile::tempdir().unwrap();let held_desc=write_artifact(held_root.path(),&held_source).unwrap();let mut held_inputs=AccountInputTimeline::load(held_root.path(),&held_desc,&["ANYUSDT".into()],cfg.clone(),&hash).unwrap();let mut held=ExecutionMatcher::create_perpetual_verification_journal(cfg.clone(),DeterministicExecutionCost::zero(),held_inputs.source_binding_hash()).unwrap();held.execute_perpetual_timeline_period(&mut held_inputs,&frames,1_500_000_000_000,&request.request_hash,true,&expiry).unwrap();let held_before=held.perpetual_snapshot().unwrap();assert_eq!(held_before.account.quantity,2);assert!(held.record_initial_funding_skip(source.funding[0].clone(),EventKey {effective_time:0,sequence:1}).is_err());assert_eq!(held.perpetual_snapshot().unwrap(),held_before);
 }


 #[test] #[ignore="explicit saved-source read-only callback/cancel diagnostic"]
 fn r3_saved_source_progress_cancel() {
  use std::cell::Cell;
  let request_path=std::env::var("R3_CALLBACK_REQUESTS").unwrap();let root=std::env::var("R3_CALLBACK_SOURCE_ROOT").unwrap();
  let requests:Vec<EngineRequestV2>=serde_json::from_slice(&std::fs::read(request_path).unwrap()).unwrap();let manifest:MarketDataBundleV3=serde_json::from_slice(&std::fs::read(std::path::Path::new(&root).join("manifest.json")).unwrap()).unwrap();
  let cancel=Cell::new(false);let count=Cell::new(0usize);let source_rows=|table:&str,rows:usize|{assert_eq!(table,"execution_rows");assert!(rows>=8192);count.set(count.get()+1);cancel.set(true);};let source_phase=|_:&str,_:&str|{};
  let result=crate::perpetual_request_contract::prepare_with_control(&requests[0],&manifest,&root,Some(crate::runtime_market_data_view::RuntimeReplayControl {canceled:&||cancel.get(),progress:&source_rows,phase_progress:&source_phase}));
  assert!(matches!(result,Err(EngineRuntimeError::Canceled)));assert_eq!(count.get(),1);
 }

}
