//! Account-only scheduling of validated funding/mark inputs into the same
//! journalled matcher. No strategy features, order generator or second matcher.
use super::*;
use crate::perpetual_account::{Config, Event, EventKind, PerpetualAccount, SameTimestampPolicy};
use crate::perpetual_account_data::{load_artifact, AccountInputDescriptor, FundingEvent, FundingMarkSource};
use sha2::{Digest, Sha256};
use std::path::Path;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum AccountInputBoundary {
    BeforeFill,
    AfterFill,
}

/// Admission of a generic target, after all available account inputs at the
/// decision time. The audit is the existing shared sizing audit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PerpetualTargetAdmission {
    Admitted {
        audit: SizingAudit,
        receipt: AdmissionReceipt,
    },
    NotSubmitted {
        audit: SizingAudit,
    },
}

/// One already-bound decision and its strictly later bar-open proxy.
/// None means no action, not flatten. The owning sealed-data runtime must
/// prove row coverage, quotes, prior capacity and strategy hold policy before
/// constructing these frames. This type is not a source seal or public CONFIG.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PerpetualPeriodFrame {
    pub decision_at: EventKey,
    pub target: Option<TargetWeightIntent>,
    pub execution: MatchingEvent,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PerpetualPeriodOutcome {
    pub admissions: Vec<Option<PerpetualTargetAdmission>>,
    pub activations: Vec<ActivationOutcome>,
    pub processed_account_inputs: usize,
    /// True only when an unchanged target is held using an actual position.
    pub held_same_target: Vec<bool>,
    /// Original financially replayable checkpoint, not a CanonicalResultBundle.
    pub receipt: PerpetualResultReceipt,
}

/// Opaque: funding history must not become a strategy-readable field series.
/// A descriptor and bundle hash must come from the owning validated manifest;
/// this adapter verifies the account attachment, not the entire market bundle.
#[derive(Clone)]
pub struct AccountInputTimeline {
    config: Config,
    source_binding: String,
    start_ns: i64,
    end_ns: i64,
    events: Vec<(u8, Event)>,
    funding_sources: std::collections::BTreeMap<String, FundingMarkSource>,
    initial_funding_skip: Option<FundingEvent>,
    initial_skip_processed: bool,
    cursor: usize,
    last_cut: Option<(i64, AccountInputBoundary)>,
    acknowledged_head: Option<JournalHead>,
    execution_context_bound: bool,
}

fn nanos(ms: i64) -> Result<i64, String> {
    ms.checked_mul(1_000_000)
        .ok_or_else(|| "account input timestamp overflow".into())
}

impl AccountInputTimeline {
    pub fn load(
        root: &Path,
        descriptor: &AccountInputDescriptor,
        symbols: &[String],
        config: Config,
        sealed_bundle_sha256: &str,
    ) -> Result<Self, String> {
        PerpetualAccount::new(config.clone()).map_err(|error| error.to_string())?;
        if sealed_bundle_sha256.len() != 64
            || !sealed_bundle_sha256.bytes().all(|c| c.is_ascii_hexdigit())
        {
            return Err("account inputs require a sealed bundle SHA256".into());
        }
        let pack = load_artifact(root, descriptor, symbols)?;
        if !pack.symbols.contains(&config.identity.instrument) {
            return Err("account input instrument is absent".into());
        }
        let start_ns = nanos(pack.start_ms)?;
        let end_ns = nanos(pack.end_exclusive_ms)?;
        let binding = serde_json::to_vec(&(
            "perpetual_account_timeline.v1",
            sealed_bundle_sha256.to_ascii_lowercase(),
            descriptor,
        ))
        .map_err(|error| error.to_string())?;
        let source_binding = format!("{:x}", Sha256::digest(&binding));
        let envelope = |kind: &str, time: i64| EventEnvelope {
            event_id: format!("account-input:{}:{kind}:{time}", descriptor.content_hash),
            effective_time: time,
            // Stable source sequence. The matcher assigns its global reducer
            // sequence; retries must retain the original command payload.
            sequence: 1,
            identity: config.identity.clone(),
        };
        let mut events = Vec::new();
        let mut funding_sources=std::collections::BTreeMap::new();
        let mut initial_funding_skip=None;
        for row in pack
            .marks
            .iter()
            .filter(|row| row.symbol == config.identity.instrument)
        {
            let event = Event::from_mark_bar(
                envelope("mark", nanos(row.available_at_proxy_ms)?),
                row,
                &config.scales,
            )
            .map_err(|error| error.to_string())?;
            events.push((0, event));
        }
        for row in pack
            .funding
            .iter()
            .filter(|row| row.symbol == config.identity.instrument)
        {
            if matches!(row.mark_source,Some(FundingMarkSource::InitialFlatSkip {..})) {
                if initial_funding_skip.replace(row.clone()).is_some() {return Err("duplicate initial funding skip".into());}
                continue;
            }
            let event = Event::from_funding(
                envelope("funding", nanos(row.funding_time_ms)?),
                row,
                &config.scales,
            )
            .map_err(|error| error.to_string())?;
            let rank = if config.same_timestamp == SameTimestampPolicy::FundingBeforeFill {
                1
            } else {
                2
            };
            if let Some(source)=&row.mark_source {funding_sources.insert(event.envelope.event_id.clone(),source.clone());}
            events.push((rank, event));
        }
        // All rows, including future rows, were converted with exact decimal
        // precision above before any financial mutation. Valuation and funding
        // marks are not order prices: the execution tick does not constrain
        // them. The shared matcher still enforces the tick on quotes and fills.
        events.sort_by_key(|(rank, event)| (event.envelope.effective_time, *rank));
        Ok(Self {
            config,
            source_binding,
            start_ns,
            end_ns,
            events,
            funding_sources,
            initial_funding_skip,
            initial_skip_processed:false,
            cursor: 0,
            last_cut: None,
            acknowledged_head: None,
            execution_context_bound: false,
        })
    }

    /// Use this combined bundle/attachment binding when creating or reopening
    /// the existing perpetual operation journal. It is not a market-data seal.
    pub fn source_binding_hash(&self) -> &str {
        &self.source_binding
    }

    pub fn processed_count(&self) -> usize {
        self.cursor + usize::from(self.initial_skip_processed)
    }

    pub(crate) fn window_ns(&self) -> (i64, i64) {
        (self.start_ns, self.end_ns)
    }

    /// A financial-period view of an already fully verified attachment.
    /// Source events retain their original identities and timestamp ordering.
    pub(crate) fn into_window(mut self, start_ns: i64, end_ns: i64) -> Result<Self, String> {
        if self.cursor != 0 || self.last_cut.is_some() || self.acknowledged_head.is_some()
            || self.execution_context_bound
        {
            return Err("account window requires a fresh unbound source".into());
        }
        if start_ns < self.start_ns || end_ns > self.end_ns || start_ns >= end_ns {
            return Err("account window is outside the verified source".into());
        }
        if (start_ns, end_ns) == (self.start_ns, self.end_ns) {
            return Ok(self);
        }
        if self.initial_funding_skip.as_ref().is_some_and(|row|nanos(row.funding_time_ms).ok()!=Some(start_ns)) {self.initial_funding_skip=None;}
        let has_opening_mark = self.events.iter().any(|(_, event)| {
            matches!(event.kind, EventKind::Mark { .. }) && event.envelope.effective_time == self.start_ns
        });
        self.events.retain(|(_, event)| {
            let time = event.envelope.effective_time;
            match &event.kind {
                EventKind::Mark { .. } => (start_ns < time || (has_opening_mark && time == start_ns)) && time <= end_ns,
                EventKind::Funding { .. } => start_ns <= time && time < end_ns,
                _ => unreachable!(),
            }
        });
        let binding = serde_json::to_vec(&(
            "perpetual_account_window.v1", &self.source_binding, start_ns, end_ns,
        )).map_err(|error| error.to_string())?;
        self.source_binding = format!("{:x}", Sha256::digest(binding));
        self.start_ns = start_ns;
        self.end_ns = end_ns;
        Ok(self)
    }

    /// The owning typed preparer adds its execution model before any writes.
    /// Rebinding a consumed or already rebound source is always a conflict.
    pub(crate) fn bind_execution_context(
        &mut self,
        expected_base: &str,
        bound: &str,
    ) -> Result<(), String> {
        if self.source_binding != expected_base
            || self.cursor != 0
            || self.last_cut.is_some()
            || self.acknowledged_head.is_some()
            || self.execution_context_bound
            || bound.len() != 64
            || !bound.bytes().all(|value| value.is_ascii_hexdigit())
        {
            return Err("execution context requires a fresh matching source".into());
        }
        self.source_binding = bound.to_owned();
        self.execution_context_bound = true;
        Ok(())
    }

    fn rank_at(&self, boundary: AccountInputBoundary) -> u8 {
        match (boundary, self.config.same_timestamp) {
            (AccountInputBoundary::AfterFill, _) => 2,
            (_, SameTimestampPolicy::FundingBeforeFill) => 1,
            (_, SameTimestampPolicy::FillBeforeFunding) => 0,
        }
    }
}

// At a shared nanosecond the pending fill still owns its declared phase
// relative to settlement. A decision strictly before execution can consume
// the complete earlier timestamp.
fn decision_boundary(submitted: i64, activation: i64) -> AccountInputBoundary {
    if submitted == activation { AccountInputBoundary::BeforeFill } else { AccountInputBoundary::AfterFill }
}

impl ExecutionMatcher {
    /// Execute an entire supplied schedule using the SAME clock, sizing,
    /// matcher, ledger and journal. Structural errors anywhere in the schedule
    /// are rejected before writes; runtime errors retain a durable prefix.
    /// Fresh journals only: this composite runner is not a resumable transaction.
    /// Open positions remain marked at period end; pending IOC orders do not.
    pub fn execute_perpetual_period(
        &mut self,
        inputs: &mut AccountInputTimeline,
        frames: &[PerpetualPeriodFrame],
        terminal_time_ns: i64,
        request_hash: &str,
    ) -> Result<PerpetualPeriodOutcome, MatcherError> {
        self.execute_perpetual_position_period(
            inputs,
            frames,
            terminal_time_ns,
            request_hash,
            false,
        )
    }

    /// The strategy's hold-until-change policy belongs at execution, where
    /// actual holdings are known, never in vector precomputation.
    pub fn execute_perpetual_position_period(
        &mut self,
        inputs: &mut AccountInputTimeline,
        frames: &[PerpetualPeriodFrame],
        terminal_time_ns: i64,
        request_hash: &str,
        hold_until_change: bool,
    ) -> Result<PerpetualPeriodOutcome, MatcherError> {
        self.execute_perpetual_target_period(inputs, frames, terminal_time_ns, request_hash, hold_until_change, false, &std::collections::BTreeMap::new())
    }

    pub(crate) fn execute_perpetual_timeline_period(&mut self, inputs:&mut AccountInputTimeline, frames:&[PerpetualPeriodFrame], terminal_time_ns:i64, request_hash:&str, hold_until_change:bool, expiry_targets:&std::collections::BTreeMap<String,TargetWeightIntent>) -> Result<PerpetualPeriodOutcome,MatcherError> {
        self.execute_perpetual_target_period(inputs, frames, terminal_time_ns, request_hash, hold_until_change, true, expiry_targets)
    }

    #[expect(clippy::too_many_arguments, reason = "Keep route, source, timeline and cancellation inputs explicit at the execution boundary")]
    fn execute_perpetual_target_period(&mut self, inputs:&mut AccountInputTimeline, frames:&[PerpetualPeriodFrame], terminal_time_ns:i64, request_hash:&str, hold_until_change:bool, typed_timeline:bool, expiry_targets:&std::collections::BTreeMap<String,TargetWeightIntent>) -> Result<PerpetualPeriodOutcome, MatcherError> {
        self.ensure_journal_healthy()?;
        let head = self.journal_head()?;
        let AccountPolicy::Perpetual(account) = &self.account else {
            return Err(MatcherError::AccountModelMismatch);
        };
        if account.configuration() != &inputs.config
            || self.journal_source_sha256.as_deref() != Some(inputs.source_binding_hash())
        {
            return Err(MatcherError::Journal("account_input_source_binding"));
        }
        if head.count != 0 || inputs.cursor != 0 || inputs.last_cut.is_some() {
            return Err(MatcherError::Journal("period_requires_fresh_journal"));
        }
        if terminal_time_ns != inputs.end_ns
            || frames.len() > inputs.config.max_events
            || request_hash.len() != 64
            || !request_hash.bytes().all(|c| c.is_ascii_hexdigit())
        {
            return Err(MatcherError::InvalidValue);
        }
        let mut previous_activation = inputs.start_ns;
        let mut event_ids = std::collections::HashSet::new();
        let mut intent_ids = std::collections::HashSet::new();
        for frame in frames {
            self.validate_matching_event_shape(&frame.execution)?;
            if frame.decision_at.effective_time < previous_activation
                || if typed_timeline {frame.execution.key <= frame.decision_at} else {frame.execution.key.effective_time <= frame.decision_at.effective_time}
                || frame.execution.key.effective_time > terminal_time_ns
                || !event_ids.insert(&frame.execution.event_id)
            {
                return Err(MatcherError::NotNextEligibleEvent);
            }
            if let Some(target) = &frame.target {
                self.validate_target_weight_intent(target)?;
                if (if typed_timeline {target.submitted_at.effective_time != frame.decision_at.effective_time || target.submitted_at <= frame.decision_at} else {target.submitted_at != frame.decision_at})
                    || target.activation != frame.execution.key
                    || !intent_ids.insert(&target.intent_id)
                {
                    return Err(MatcherError::NotNextEligibleEvent);
                }
            }
            previous_activation = frame.execution.key.effective_time;
        }
        let mut admissions = Vec::with_capacity(frames.len());
        let mut activations = Vec::with_capacity(frames.len());
        let mut held_same_target = Vec::with_capacity(frames.len());
        let mut last_target = None;
        let mut pending_expiry: Option<String> = None;
        for frame in frames {
            let scheduled_close = typed_timeline && frame.execution.event_id.contains("::close::") && frame.target.as_ref().is_some_and(|t|t.target.numerator==0);
            if typed_timeline && !scheduled_close && !expiry_targets.is_empty() && frame.target.as_ref().is_some_and(|t|t.target.numerator!=0) {
                if let Some(order_id)=pending_expiry.take() {
                    if self.orders.get(&order_id).is_some_and(|order|order.remaining().unwrap_or(0)>0) {
                        self.advance_account_inputs(inputs,frame.decision_at.effective_time,decision_boundary(frame.decision_at.effective_time, frame.execution.key.effective_time))?;
                        self.request_cancel(&order_id,&format!("{}::reset-cancel",frame.execution.event_id),frame.decision_at.clone())?;
                        self.acknowledge_cancel(&order_id,&format!("{}::reset-cancel-ack",frame.execution.event_id),frame.decision_at.clone())?;
                    }
                }
            }
            let held = if let Some(target) = &frame.target {
                let actual = self.perpetual_snapshot()?.account.quantity;
                hold_until_change
                    && last_target.as_ref() == Some(&target.target)
                    && actual != 0
                    && actual.signum() == target.target.numerator.signum()
            } else {
                false
            };
            let admission = match &frame.target {
                Some(target) if !held && !scheduled_close => {
                    Some(self.admit_perpetual_target_weight_ordered(inputs, target.clone(), typed_timeline)?)
                }
                _ => {
                    self.advance_account_inputs(
                        inputs,
                        frame.decision_at.effective_time,
                        decision_boundary(frame.decision_at.effective_time, frame.execution.key.effective_time),
                    )?;
                    None
                }
            };
            let activation =
                self.activate_perpetual_bar_phase(inputs, frame.execution.clone(), if typed_timeline {Some(if scheduled_close {"close"}else{"open"})}else{None})?;
            if scheduled_close {pending_expiry=None;}
            if let Some(expiry)=frame.target.as_ref().and_then(|t|expiry_targets.get(&t.intent_id)) {
                // The entry fill is real before reducing its actual quantity.
                if self.perpetual_snapshot()?.account.quantity!=0 {
                    if let PerpetualTargetAdmission::Admitted {receipt,..}=self.admit_perpetual_target_weight_ordered(inputs,expiry.clone(),true)? {pending_expiry=Some(receipt.order_id);}
                }
            }
            admissions.push(admission);
            activations.push(activation);
            held_same_target.push(held);
            if let Some(target) = &frame.target {
                last_target = Some(target.target.clone());
            }
        }
        self.advance_account_inputs(inputs, terminal_time_ns, AccountInputBoundary::AfterFill)?;
        if inputs.cursor != inputs.events.len()
            || self
                .orders
                .values()
                .any(|order| order.remaining().unwrap_or(1) != 0)
            || self.reserved_margin != 0
        {
            return Err(MatcherError::Journal("period_not_terminal"));
        }
        Ok(PerpetualPeriodOutcome {
            admissions,
            activations,
            processed_account_inputs: inputs.processed_count(),
            held_same_target,
            receipt: self.perpetual_result_receipt(request_hash)?,
        })
    }

    /// Coordinate account inputs, existing target sizing and existing order
    /// admission. The decision uses only inputs available by submitted_at;
    /// its bar-open activation must be at a strictly later timestamp.
    /// No strategy or indicator is evaluated here. A failure can leave a
    /// durable input prefix: stop and recover through the existing journal.
    /// This composite operation is not a transaction or an admission retry API.
    pub fn admit_perpetual_target_weight(
        &mut self,
        inputs: &mut AccountInputTimeline,
        target: TargetWeightIntent,
    ) -> Result<PerpetualTargetAdmission, MatcherError> {
        self.admit_perpetual_target_weight_ordered(inputs, target, false)
    }

    fn admit_perpetual_target_weight_ordered(&mut self, inputs:&mut AccountInputTimeline, target:TargetWeightIntent, typed_timeline:bool) -> Result<PerpetualTargetAdmission,MatcherError> {
        if !matches!(&self.account, AccountPolicy::Perpetual(_)) {
            return Err(MatcherError::AccountModelMismatch);
        }
        self.validate_target_weight_intent(&target)?;
        if if typed_timeline {target.activation <= target.submitted_at} else {target.activation.effective_time <= target.submitted_at.effective_time} {
            return Err(MatcherError::NotNextEligibleEvent);
        }
        self.advance_account_inputs(
            inputs,
            target.submitted_at.effective_time,
            decision_boundary(target.submitted_at.effective_time, target.activation.effective_time),
        )?;
        let flatten = target.target.numerator == 0;
        match self.size_target_weight(target)? {
            TargetSizingOutcome::NotSubmitted { audit } => {
                Ok(PerpetualTargetAdmission::NotSubmitted { audit })
            }
            TargetSizingOutcome::Order { intent, audit } => {
                let receipt = if flatten {
                    self.admit_reduce_only(intent)?
                } else {
                    self.admit(intent)?
                };
                Ok(PerpetualTargetAdmission::Admitted { audit, receipt })
            }
        }
    }

    /// Coordinate the declared funding/mark phases around the SAME matcher
    /// bar-open proxy. The result is returned only after post-fill inputs are
    /// durable. A retry at the same completed cut uses existing matching-event
    /// deduplication; a different event is still subject to original causality.
    pub fn activate_perpetual_next_bar_open_proxy(
        &mut self,
        inputs: &mut AccountInputTimeline,
        event: MatchingEvent,
    ) -> Result<ActivationOutcome, MatcherError> {
        self.activate_perpetual_bar_phase(inputs,event,None)
    }

    fn activate_perpetual_bar_phase(&mut self,inputs:&mut AccountInputTimeline,event:MatchingEvent,phase:Option<&str>)->Result<ActivationOutcome,MatcherError> {
        let time = event.key.effective_time;
        let boundary = if inputs.last_cut == Some((time, AccountInputBoundary::AfterFill)) {
            AccountInputBoundary::AfterFill
        } else {
            AccountInputBoundary::BeforeFill
        };
        // Also verify the source/config/cursor binding on a completed retry,
        // before the matching operation can touch this account.
        self.advance_account_inputs(inputs, time, boundary)?;
        let outcome = if let Some(phase)=phase {self.activate_typed_perpetual_bar_proxy(event,phase)?} else {self.activate_next_bar_open_proxy(event)?};
        // A timeline can execute a close and the adjacent open at one UTC
        // instant. Consume post-fill settlements after the last such action.
        // The next strictly later cut (or the terminal cut) drains them.
        if phase.is_none() {
            self.advance_account_inputs(inputs, time, AccountInputBoundary::AfterFill)?;
        }
        Ok(outcome)
    }

    /// Advance only the account side of the event clock. Call BeforeFill,
    /// the shared activation method, then AfterFill at an execution timestamp.
    /// Each input is an existing atomic journal operation. A later failure
    /// leaves a committed prefix; stop the run and recover that prefix.
    pub fn advance_account_inputs(
        &mut self,
        inputs: &mut AccountInputTimeline,
        through_ns: i64,
        boundary: AccountInputBoundary,
    ) -> Result<usize, MatcherError> {
        let head = self.journal_head()?;
        let AccountPolicy::Perpetual(account) = &self.account else {
            return Err(MatcherError::AccountModelMismatch);
        };
        if account.configuration() != &inputs.config
            || self.journal_source_sha256.as_deref() != Some(inputs.source_binding_hash())
        {
            return Err(MatcherError::Journal("account_input_source_binding"));
        }
        // A consumed in-memory cursor must never skip inputs in another run
        // or in a journal restored to an earlier/divergent committed prefix.
        if let Some(previous) = &inputs.acknowledged_head {
            let matches = if head.count == previous.count {
                head == *previous
            } else if head.count < previous.count {
                false
            } else if previous.count == 0 {
                inputs.cursor == 0
            } else {
                self.journal
                    .as_ref()
                    .unwrap()
                    .row(previous.count)
                    .map_err(MatcherError::Sink)?
                    .digest
                    == previous.digest
            };
            if !matches {
                return Err(MatcherError::Journal("account_input_cursor_prefix"));
            }
        }
        let cut = (through_ns, boundary);
        let rank = inputs.rank_at(boundary);
        // The source and journal prefix were verified above. A second action
        // at the same sealed cut has no new mark or funding row to consume.
        if inputs.last_cut == Some(cut)
            && account.last_ordering().is_none_or(|(time, _, _)| time <= through_ns)
        {
            return Ok(0);
        }
        if through_ns < inputs.start_ns
            || through_ns > inputs.end_ns
            || inputs.last_cut.is_some_and(|previous| cut < previous)
            || account
                .last_ordering()
                .is_some_and(|(time, phase, _)| (time, phase) > (through_ns, rank))
        {
            return Err(MatcherError::Perpetual(perpetual_account::Error::Causality));
        }
        let first = inputs.processed_count();
        if !inputs.initial_skip_processed {
            if let Some(row)=&inputs.initial_funding_skip {
                self.record_initial_funding_skip(row.clone(),EventKey {effective_time:inputs.start_ns,sequence:1})?;
                inputs.initial_skip_processed=true;
                inputs.acknowledged_head=Some(self.journal_head()?);
            }
        }
        while let Some((event_rank, event)) = inputs.events.get(inputs.cursor) {
            if (event.envelope.effective_time, *event_rank) > (through_ns, rank) {
                break;
            }
            let key = EventKey {
                effective_time: event.envelope.effective_time,
                sequence: event.envelope.sequence,
            };
            match &event.kind {
                EventKind::Mark { price } => {
                    self.apply_mark(&event.envelope.event_id, key, Some(*price))?
                }
                EventKind::Funding {
                    settlement_id,
                    rate_numerator,
                    rate_scale,
                    mark_price,
                } => {
                    self.apply_funding_with_source(
                        &event.envelope.event_id,
                        key,
                        settlement_id,
                        *rate_numerator,
                        *rate_scale,
                        *mark_price,
                        inputs.funding_sources.get(&event.envelope.event_id).cloned(),
                    )?;
                }
                _ => unreachable!(),
            }
            inputs.cursor += 1;
            inputs.acknowledged_head = Some(self.journal_head()?);
        }
        inputs.last_cut = Some(cut);
        inputs.acknowledged_head = Some(self.journal_head()?);
        Ok(inputs.processed_count() - first)
    }
}
