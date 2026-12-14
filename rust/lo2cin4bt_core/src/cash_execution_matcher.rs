//! F3B-1 admission/reservation and explicit IOC matching boundary.
//! Cash and perpetual accounts share timing, capacity, fills and cancellation.

use crate::cash_quantity::cash_event_sink::CashEventSink;
use crate::cash_quantity::{
    price_quantity_to_money, round_half_even, Atom, CashQuantityReducer, EventEnvelope,
    ReducerConfig, ReducerError, ReducerEvent, ReducerIdentity, ReducerSnapshot, ScaleSpec, Side,
    ValuationSnapshot,
};
use crate::perpetual_account;
use std::collections::HashMap;
#[path = "execution_account_policy.rs"]
mod account_policy;
use account_policy::AccountPolicy;
#[path = "perpetual_input_timeline.rs"]
mod perpetual_input_timeline;
#[path = "perpetual_execution_journal.rs"]
pub(crate) mod perpetual_journal;
#[path = "perpetual_result_receipt.rs"]
mod perpetual_result;
pub use crate::cash_quantity::cash_event_sink::execution_journal::JournalHead;
pub use perpetual_input_timeline::{
    AccountInputBoundary, AccountInputTimeline, PerpetualPeriodFrame, PerpetualPeriodOutcome,
    PerpetualTargetAdmission,
};
pub(crate) use perpetual_journal::{visit_bound_perpetual_rows, visit_perpetual_rows, PerpetualJournalRow};
pub use perpetual_result::{validate_perpetual_result_receipt, PerpetualResultReceipt};
pub(crate) use perpetual_result::financial_snapshot as perpetual_financial_snapshot;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventKey {
    pub effective_time: i64,
    pub sequence: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceQuote {
    pub price: Atom,
    pub available_at: EventKey,
    pub identity: ReducerIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PriorCompletedCapacity {
    pub quantity: Atom,
    pub completed_at: EventKey,
    pub source_id: String,
    pub identity: ReducerIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MatchingEvent {
    pub event_id: String,
    pub key: EventKey,
    pub raw_price: Atom,
    pub capacity: Option<PriorCompletedCapacity>,
    pub identity: ReducerIdentity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub enum TimeInForce {
    IocMarket,
    Day,
    Gtc,
    Limit,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExplicitOrderIntent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cash_budget_limit_atoms: Option<Atom>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_metadata: Option<crate::cash_quantity::cash_event_sink::CashOrderMetadata>,
    pub event_id: String,
    pub order_id: String,
    pub side: Side,
    pub quantity: Atom,
    pub submitted_at: EventKey,
    pub activation: EventKey,
    pub reference: ReferenceQuote,
    pub time_in_force: TimeInForce,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeterministicFeeModel {
    pub fixed_fee: Atom,
    pub notional_bps: Atom,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeterministicSlippageModel {
    pub bps: Atom,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeterministicExecutionCost {
    pub fee: DeterministicFeeModel,
    pub slippage: DeterministicSlippageModel,
    pub max_fills_per_order: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExactWeight {
    pub numerator: Atom,
    pub denominator: Atom,
}

impl ExactWeight {
    pub(crate) fn from_json(value: &serde_json::Value) -> Result<Self, &'static str> {
        let fail = || "allocation weight cannot be represented as an exact i64 ratio";
        let raw = value.as_number().ok_or_else(fail)?.to_string();
        let (mantissa, exponent) = match raw.split_once(['e', 'E']) {
            Some((m, e)) => (m, e.parse::<i32>().map_err(|_| fail())?),
            None => (raw.as_str(), 0),
        };
        let fraction = mantissa.split_once('.').map_or(0, |(_, f)| f.len() as i32);
        let scale = fraction.checked_sub(exponent).ok_or_else(fail)?;
        let mut numerator = mantissa
            .replace('.', "")
            .parse::<i128>()
            .map_err(|_| fail())?;
        let mut denominator = 1_i128;
        let power = 10_i128.checked_pow(scale.unsigned_abs()).ok_or_else(fail)?;
        if scale >= 0 {
            denominator = power;
        } else {
            numerator = numerator.checked_mul(power).ok_or_else(fail)?;
        }
        let (mut a, mut b) = (numerator.checked_abs().ok_or_else(fail)?, denominator);
        while b != 0 {
            (a, b) = (b, a % b);
        }
        Ok(Self {
            numerator: i64::try_from(numerator / a).map_err(|_| fail())?,
            denominator: i64::try_from(denominator / a).map_err(|_| fail())?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetWeightIntent {
    pub intent_id: String,
    pub target: ExactWeight,
    pub submitted_at: EventKey,
    pub activation: EventKey,
    pub reference: ReferenceQuote,
    pub time_in_force: TimeInForce,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SizingAudit {
    pub intent_id: String,
    pub requested_target: ExactWeight,
    pub equity: Atom,
    pub current_market_value: Atom,
    pub held_quantity: Atom,
    pub reference_price: Atom,
    /// Desired change in mark-valued exposure; diagnostic, not a contract count.
    pub desired_delta_numerator: i128,
    pub desired_delta_denominator: i128,
    pub rounded_target_market_value: Atom,
    /// Final position at the reference price, rounded toward zero.
    pub rounded_target_quantity: Option<Atom>,
    pub derived_quantity: Atom,
    pub reduction_reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(clippy::large_enum_variant, reason = "Keep the public variant payload type and its construction contract stable")]
pub enum TargetSizingOutcome {
    Order {
        intent: ExplicitOrderIntent,
        audit: SizingAudit,
    },
    NotSubmitted {
        audit: SizingAudit,
    },
}

impl DeterministicExecutionCost {
    pub fn zero() -> Self {
        Self {
            fee: DeterministicFeeModel {
                fixed_fee: 0,
                notional_bps: 0,
            },
            slippage: DeterministicSlippageModel { bps: 0 },
            max_fills_per_order: 1,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MatcherError {
    NotImplemented,
    Journal(&'static str),
    AccountModelMismatch,
    InsufficientAvailableMargin,
    ReduceOnlyExceeded,
    Perpetual(perpetual_account::Error),
    IdentityMismatch,
    InvalidValue,
    UnsupportedTimeInForce,
    InsufficientAvailableCash,
    SellReservationExceeded,
    ReferenceUnavailable,
    MissingCapacity,
    PriorCapacityInvalid,
    NotNextEligibleEvent,
    DuplicateMatchingEvent,
    MatchingEventConflict,
    UnknownOrder,
    TerminalOrder,
    UnsupportedMultiSlice,
    InvalidFeeModel,
    InvalidSlippageModel,
    ValuationUnavailable,
    TargetWeightInvalid,
    Reducer(ReducerError),
    Sink(crate::cash_quantity::cash_event_sink::SinkError),
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionReceipt {
    pub order_id: String,
    pub submitted_quantity: Atom,
    pub accepted_quantity: Atom,
    pub reserved_buy_cash: Atom,
    pub reserved_sell_quantity: Atom,
    pub acceptance_sequence: u64,
    pub reserved_margin: Atom,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppliedFill {
    pub order_id: String,
    pub quantity: Atom,
    pub price: Atom,
    /// Original account receipt, retained only for display attribution; old journals lack it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_receipt: Option<perpetual_account::Receipt>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancellationRecord {
    pub order_id: String,
    pub quantity: Atom,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivationOutcome {
    pub fills: Vec<AppliedFill>,
    pub cancellations: Vec<CancellationRecord>,
    pub consumed_capacity: Atom,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MatcherSnapshot {
    pub reducer: ReducerSnapshot,
    pub reserved_buy_cash: Atom,
    pub reserved_sell_quantity: Atom,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PerpetualMatcherSnapshot {
    pub account: perpetual_account::Snapshot,
    pub reserved_margin: Atom,
    pub available_margin: Atom,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct OrderState {
    #[serde(default)]
    cash_budget_limit_atoms: Option<Atom>,
    #[serde(default)]
    cash_budget_spent_atoms: Atom,
    order_id: String,
    side: Side,
    requested: Atom,
    filled: Atom,
    canceled: Atom,
    cancel_requested: bool,
    activation: EventKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    submitted: Option<EventKey>,
    acceptance_sequence: u64,
    reserved_buy_cash: Atom,
    reserved_sell_quantity: Atom,
    reserved_margin: Atom,
    reduce_only: bool,
}
impl OrderState {
    fn remaining(&self) -> Result<Atom, MatcherError> {
        self.requested
            .checked_sub(self.filled)
            .and_then(|v| v.checked_sub(self.canceled))
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))
    }
}

pub struct ExecutionMatcher {
    config: ReducerConfig,
    account: AccountPolicy,
    cost_model: DeterministicExecutionCost,
    orders: HashMap<String, OrderState>,
    seen_matching_events: HashMap<String, MatchingEvent>,
    reserved_buy_cash: Atom,
    reserved_sell_quantity: Atom,
    reserved_margin: Atom,
    next_acceptance_sequence: u64,
    next_reducer_sequence: u64,
    journal: Option<crate::cash_quantity::cash_event_sink::execution_journal::ExecutionJournal>,
    journal_failed: bool,
    journal_source_sha256: Option<String>,
}

pub(crate) struct CashMatcherCheckpoint {
    reducer: crate::cash_quantity::CashReducerCheckpoint,
    orders: HashMap<String, OrderState>,
    reserved_buy_cash: Atom,
    reserved_sell_quantity: Atom,
    reserved_margin: Atom,
    next_acceptance_sequence: u64,
    next_reducer_sequence: u64,
}

impl ExecutionMatcher {
    pub(crate) fn private_cash_sink(&self) -> Result<std::sync::Arc<std::sync::Mutex<CashEventSink>>, MatcherError> {
        let AccountPolicy::Cash(reducer) = &self.account else {
            return Err(MatcherError::AccountModelMismatch);
        };
        reducer.cash_sink().ok_or(MatcherError::Journal("cash_sink_missing"))
    }

    pub(crate) fn commit_private_cash_run(&self) -> Result<(), MatcherError> {
        let handle = self.private_cash_sink()?;
        let sink = handle.lock().map_err(|_| MatcherError::Journal("cash_sink_poisoned"))?;
        sink.commit_run().map_err(MatcherError::Sink)
    }

    pub(crate) fn intent_identity(&self) -> &ReducerIdentity {
        &self.config.identity
    }

    pub(crate) fn cash_basket_checkpoint(
        &self, wallet: &crate::cash_wallet::CashWallet,
        sink: &std::sync::Arc<std::sync::Mutex<CashEventSink>>, session: &str,
    ) -> Result<CashMatcherCheckpoint, MatcherError> {
        let AccountPolicy::Cash(reducer) = &self.account else {
            return Err(MatcherError::AccountModelMismatch);
        };
        Ok(CashMatcherCheckpoint {
            reducer: reducer.basket_checkpoint(wallet, sink, session).map_err(MatcherError::Reducer)?,
            orders: self.orders.clone(),
            reserved_buy_cash: self.reserved_buy_cash,
            reserved_sell_quantity: self.reserved_sell_quantity,
            reserved_margin: self.reserved_margin,
            next_acceptance_sequence: self.next_acceptance_sequence,
            next_reducer_sequence: self.next_reducer_sequence,
        })
    }

    pub(crate) fn restore_cash_basket(&mut self, before: CashMatcherCheckpoint, session: &str) {
        let AccountPolicy::Cash(reducer) = &mut self.account else {
            unreachable!("only a cash matcher can create a cash checkpoint");
        };
        reducer.restore_basket(before.reducer, session);
        self.orders = before.orders;
        self.reserved_buy_cash = before.reserved_buy_cash;
        self.reserved_sell_quantity = before.reserved_sell_quantity;
        self.reserved_margin = before.reserved_margin;
        self.next_acceptance_sequence = before.next_acceptance_sequence;
        self.next_reducer_sequence = before.next_reducer_sequence;
    }

    /// Shared non-mutating shape checks for both individual activations and
    /// a complete period's preflight. Journal/capital checks remain at execution.
    fn validate_matching_event_shape(&self, event: &MatchingEvent) -> Result<(), MatcherError> {
        if event.event_id.is_empty()
            || (matches!(&self.account, AccountPolicy::Perpetual(_))
                && event.key.effective_time < 0)
        {
            return Err(MatcherError::InvalidValue);
        }
        self.validate_identity(&event.identity)?;
        validate_positive_increment(event.raw_price, self.config.scales.price_increment)?;
        let capacity = event
            .capacity
            .as_ref()
            .ok_or(MatcherError::MissingCapacity)?;
        self.validate_identity(&capacity.identity)?;
        if capacity.source_id.is_empty() || capacity.completed_at >= event.key {
            return Err(MatcherError::PriorCapacityInvalid);
        }
        validate_positive_increment(capacity.quantity, self.config.scales.quantity_increment)?;
        Ok(())
    }

    pub fn attach_shared_account(&mut self, wallet: crate::cash_quantity::cash_wallet::CashWallet,
        sink: Option<std::sync::Arc<std::sync::Mutex<CashEventSink>>>) -> Result<(), MatcherError> {
        match &mut self.account {
            AccountPolicy::Cash(account) => account.attach_shared_account(wallet, sink).map_err(MatcherError::Reducer),
            _ => Err(MatcherError::AccountModelMismatch),
        }
    }
    pub(crate) fn available_cash_after_reservations(&self) -> Result<Atom,MatcherError> {
        match &self.account {
            AccountPolicy::Cash(a) if a.wallet().stock_policy().map_err(MatcherError::Reducer)?.is_some()=>a.wallet().free_cash().map_err(MatcherError::Reducer),
            _=>self.account.cash_snapshot()?.cash.checked_sub(self.global_reserved_buy_cash()?).ok_or(MatcherError::Reducer(ReducerError::Overflow))
        }
    }
    pub(crate) fn cash_budget_quantity(&self, reference_price: Atom, budget: Atom) -> Result<Atom,MatcherError> {
        if budget<0 || !matches!(&self.account,AccountPolicy::Cash(_)) { return Err(MatcherError::InvalidValue); }
        let maximum=derive_quantity(budget as i128,1,reference_price,&self.config.scales)?;
        let price=effective_price(reference_price,Side::Buy,self.cost_model.slippage.bps,self.config.scales.price_increment)?;
        affordable_quantity(price,maximum,budget.min(self.available_cash_after_reservations()?.max(0)),&self.config.scales,&self.cost_model.fee)
    }
    fn global_reserved_margin(&self)->Result<Atom,MatcherError> {
        match &self.account {AccountPolicy::Cash(a) if a.wallet().stock_policy().map_err(MatcherError::Reducer)?.is_some()=>a.wallet().risk_reserved().map_err(MatcherError::Reducer),_=>Ok(self.reserved_margin)}
    }
    fn global_reserved_buy_cash(&self) -> Result<Atom, MatcherError> {
        match &self.account {
            AccountPolicy::Cash(account) => account.wallet().reserved().map_err(MatcherError::Reducer),
            _ => Ok(self.reserved_buy_cash),
        }
    }
    fn sync_reservation(&self) -> Result<(), MatcherError> {
        if let AccountPolicy::Cash(account) = &self.account {
            account.wallet().reserve(&self.config.identity.instrument, self.reserved_buy_cash).map_err(MatcherError::Reducer)?;
            if account.wallet().stock_policy().map_err(MatcherError::Reducer)?.is_some() {account.wallet().reserve_stock_risk(&self.config.identity.instrument,self.reserved_margin).map_err(MatcherError::Reducer)?;}
        }
        Ok(())
    }
    fn global_sequence(&self) -> u64 {
        match &self.account { AccountPolicy::Cash(account) => account.wallet().next_sequence(), _ => self.next_reducer_sequence }
    }

    pub fn new(config: ReducerConfig) -> Result<Self, MatcherError> {
        Self::new_with_cost(config, DeterministicExecutionCost::zero())
    }
    pub fn new_with_cost(
        config: ReducerConfig,
        cost_model: DeterministicExecutionCost,
    ) -> Result<Self, MatcherError> {
        Self::new_with_optional_sink(config, cost_model, None)
    }
    pub fn new_with_sink(config: ReducerConfig, sink: CashEventSink) -> Result<Self, MatcherError> {
        Self::new_with_optional_sink(config, DeterministicExecutionCost::zero(), Some(sink))
    }
    pub fn new_with_cost_and_sink(
        config: ReducerConfig,
        cost_model: DeterministicExecutionCost,
        sink: CashEventSink,
    ) -> Result<Self, MatcherError> {
        Self::new_with_optional_sink(config, cost_model, Some(sink))
    }
    fn new_with_optional_sink(
        config: ReducerConfig,
        cost_model: DeterministicExecutionCost,
        sink: Option<CashEventSink>,
    ) -> Result<Self, MatcherError> {
        validate_cost_model(&cost_model)?;
        let sink = match sink {
            Some(sink) => {
                let context = crate::cash_quantity::cash_event_sink::CanonicalContext {
                    model_key: "execution_matcher.v230".into(),
                    source_key: "prior_completed_capacity".into(),
                    currency_key: config.identity.base_currency.clone(),
                    cost_policy_key: format!(
                        "fixed:{}:bps:{}:slippage:{}:maxfills:{}",
                        cost_model.fee.fixed_fee,
                        cost_model.fee.notional_bps,
                        cost_model.slippage.bps,
                        cost_model.max_fills_per_order
                    ),
                    reservation_policy_key: "own-order-reserve-plus-unreserved".into(),
                    account_state_key: format!(
                        "{}:{}",
                        config.identity.account_id, config.initial_cash
                    ),
                    scales_key: format!(
                        "{}:{}:{}:{}:{}:{}",
                        config.scales.money_scale,
                        config.scales.price_scale,
                        config.scales.quantity_scale,
                        config.scales.money_increment,
                        config.scales.price_increment,
                        config.scales.quantity_increment
                    ),
                };
                Some(
                    sink.with_context_if_empty(context)
                        .map_err(MatcherError::Sink)?,
                )
            }
            None => None,
        };
        let reducer = match sink {
            Some(sink) => CashQuantityReducer::new_with_sink(config.clone(), sink),
            None => CashQuantityReducer::new(config.clone()),
        }
        .map_err(MatcherError::Reducer)?;
        Ok(Self {
            config,
            account: AccountPolicy::Cash(reducer),
            cost_model,
            orders: HashMap::new(),
            seen_matching_events: HashMap::new(),
            reserved_buy_cash: 0,
            reserved_sell_quantity: 0,
            reserved_margin: 0,
            next_acceptance_sequence: 1,
            next_reducer_sequence: 1,
            journal: None,
            journal_failed: false,
            journal_source_sha256: None,
        })
    }
    pub fn new_perpetual(
        config: perpetual_account::Config,
        cost_model: DeterministicExecutionCost,
    ) -> Result<Self, MatcherError> {
        validate_cost_model(&cost_model)?;
        let common = ReducerConfig {
            identity: config.identity.clone(),
            scales: config.scales.clone(),
            initial_cash: config.initial_wallet,
        };
        let account =
            perpetual_account::PerpetualAccount::new(config).map_err(MatcherError::Perpetual)?;
        Ok(Self {
            config: common,
            account: AccountPolicy::Perpetual(account),
            cost_model,
            orders: HashMap::new(),
            seen_matching_events: HashMap::new(),
            reserved_buy_cash: 0,
            reserved_sell_quantity: 0,
            reserved_margin: 0,
            next_acceptance_sequence: 1,
            next_reducer_sequence: 1,
            journal: None,
            journal_failed: false,
            journal_source_sha256: None,
        })
    }
    pub fn perpetual_snapshot(&self) -> Result<PerpetualMatcherSnapshot, MatcherError> {
        self.ensure_journal_healthy()?;
        let AccountPolicy::Perpetual(account) = &self.account else {
            return Err(MatcherError::AccountModelMismatch);
        };
        let snapshot = account.snapshot().map_err(MatcherError::Perpetual)?;
        let available_margin = snapshot
            .available_after_position_margin
            .checked_sub(self.reserved_margin)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        Ok(PerpetualMatcherSnapshot {
            account: snapshot,
            reserved_margin: self.reserved_margin,
            available_margin,
        })
    }
    fn apply_funding_unrecorded(
        &mut self,
        event_id: &str,
        key: EventKey,
        settlement_id: &str,
        rate_numerator: i64,
        rate_scale: u32,
        mark_price: Atom,
    ) -> Result<(), MatcherError> {
        let AccountPolicy::Perpetual(account) = &mut self.account else {
            return Err(MatcherError::AccountModelMismatch);
        };
        let sequence = self.next_reducer_sequence.max(key.sequence);
        let next = sequence
            .checked_add(1)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        account
            .apply(perpetual_account::Event {
                envelope: EventEnvelope {
                    event_id: event_id.into(),
                    effective_time: key.effective_time,
                    sequence,
                    identity: self.config.identity.clone(),
                },
                kind: perpetual_account::EventKind::Funding {
                    settlement_id: settlement_id.into(),
                    rate_numerator,
                    rate_scale,
                    mark_price,
                },
            })
            .map_err(MatcherError::Perpetual)?;
        self.next_reducer_sequence = next;
        Ok(())
    }
    pub fn activate_with_slices(
        &mut self,
        event: MatchingEvent,
        slice_count: u32,
    ) -> Result<ActivationOutcome, MatcherError> {
        if slice_count != 1 {
            return Err(MatcherError::UnsupportedMultiSlice);
        }
        self.activate(event)
    }
    fn apply_mark_unrecorded(
        &mut self,
        event_id: &str,
        key: EventKey,
        price: Option<Atom>,
    ) -> Result<(), MatcherError> {
        self.apply_reducer_event(event_id, &key, |envelope| ReducerEvent::Mark {
            envelope,
            price,
        })
    }
    pub fn size_target_weight(
        &self,
        intent: TargetWeightIntent,
    ) -> Result<TargetSizingOutcome, MatcherError> {
        self.validate_target_weight_intent(&intent)?;
        self.size_validated_target_weight(intent)
    }

    fn validate_target_weight_intent(
        &self,
        intent: &TargetWeightIntent,
    ) -> Result<(), MatcherError> {
        self.ensure_journal_healthy()?;
        if intent.intent_id.is_empty()
            || intent.target.denominator <= 0
            || (matches!(&self.account, AccountPolicy::Cash(_))
                && (intent.target.numerator < 0
                    || intent.target.numerator > intent.target.denominator))
        {
            return Err(MatcherError::TargetWeightInvalid);
        }
        if intent.time_in_force != TimeInForce::IocMarket {
            return Err(MatcherError::UnsupportedTimeInForce);
        }
        self.validate_identity(&intent.reference.identity)?;
        if (matches!(&self.account, AccountPolicy::Perpetual(_))
            && (intent.submitted_at.effective_time < 0 || intent.activation.effective_time < 0))
            || intent.activation < intent.submitted_at
        {
            return Err(MatcherError::NotNextEligibleEvent);
        }
        if intent.reference.available_at > intent.submitted_at {
            return Err(MatcherError::ReferenceUnavailable);
        }
        validate_positive_increment(intent.reference.price, self.config.scales.price_increment)?;
        Ok(())
    }

    fn size_validated_target_weight(
        &self,
        intent: TargetWeightIntent,
    ) -> Result<TargetSizingOutcome, MatcherError> {
        let (equity, current_market_value, held_quantity, last_key) = self.account.sizing_view()?;
        if equity <= 0
            && intent.target.numerator != 0
            && matches!(&self.account, AccountPolicy::Perpetual(_))
        {
            return Err(MatcherError::ValuationUnavailable);
        }
        if let Some((last_time, last_sequence)) = last_key {
            // Perpetual source keys and internal journal sequence numbers
            // belong to different domains. Account commands assign their own
            // monotonic reducer sequence and phase. A source decision can be
            // at the exact publication time after the account input is applied.
            // Cash retains its existing external-event ordering contract.
            let stale = if matches!(&self.account, AccountPolicy::Perpetual(_)) {
                intent.submitted_at.effective_time < last_time
            } else {
                (
                    intent.submitted_at.effective_time,
                    intent.submitted_at.sequence,
                ) <= (last_time, last_sequence)
            };
            if stale {
                return Err(MatcherError::NotNextEligibleEvent);
            }
        }
        let denominator = intent.target.denominator as i128;
        let desired_delta_numerator = (intent.target.numerator as i128)
            .checked_mul(equity as i128)
            .and_then(|v| v.checked_sub((current_market_value as i128).checked_mul(denominator)?))
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        let desired_delta_denominator = denominator;
        let exact_flatten =
            matches!(&self.account, AccountPolicy::Perpetual(_)) && intent.target.numerator == 0;
        let (quantity, side, rounded_target_quantity) =
            if matches!(&self.account, AccountPolicy::Perpetual(_)) {
                // Equity is marked, but contract counts use one reference price.
                // Round the FINAL target, then subtract actual held contracts.
                // Dividing a mark-valued delta by another price can even choose
                // the wrong side; rounding the close order can leave excess risk.
                let target_notional = (intent.target.numerator as i128)
                    .checked_abs()
                    .and_then(|v| v.checked_mul(equity as i128))
                    .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                let target_quantity = derive_quantity(
                    target_notional,
                    denominator,
                    intent.reference.price,
                    &self.config.scales,
                )?
                .checked_mul(intent.target.numerator.signum())
                .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                let signed_delta = (target_quantity as i128) - (held_quantity as i128);
                let quantity = Atom::try_from(signed_delta.abs())
                    .map_err(|_| MatcherError::Reducer(ReducerError::Overflow))?;
                (
                    quantity,
                    if signed_delta > 0 {
                        Side::Buy
                    } else {
                        Side::Sell
                    },
                    Some(target_quantity),
                )
            } else {
                // Round the final cash target on the reference-price grid first.
                let target_notional = (intent.target.numerator as i128)
                    .checked_mul(equity as i128)
                    .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                let target_quantity = derive_quantity(
                    target_notional,
                    denominator,
                    intent.reference.price,
                    &self.config.scales,
                )?;
                let signed_delta = (target_quantity as i128) - (held_quantity as i128);
                let quantity = Atom::try_from(signed_delta.abs())
                    .map_err(|_| MatcherError::Reducer(ReducerError::Overflow))?;
                (
                    quantity,
                    if signed_delta > 0 {
                        Side::Buy
                    } else {
                        Side::Sell
                    },
                    Some(target_quantity),
                )
            };
        let original_quantity = quantity;
        let quantity = if side == Side::Buy {
            if let AccountPolicy::Cash(cash) = &self.account {
                let spendable = cash.cash().checked_sub(self.global_reserved_buy_cash()?)
                    .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                let price = effective_price(intent.reference.price, Side::Buy,
                    self.cost_model.slippage.bps, self.config.scales.price_increment)?;
                affordable_quantity(price, quantity, spendable, &self.config.scales, &self.cost_model.fee)?
            } else { quantity }
        } else { quantity };
        let rounded_target_market_value = if quantity == 0 {
            0
        } else {
            price_quantity_to_money(intent.reference.price, quantity, &self.config.scales)
                .map_err(MatcherError::Reducer)?
        };
        let audit = SizingAudit {
            intent_id: intent.intent_id.clone(),
            requested_target: intent.target.clone(),
            equity,
            current_market_value,
            held_quantity,
            reference_price: intent.reference.price,
            desired_delta_numerator,
            desired_delta_denominator,
            rounded_target_market_value,
            rounded_target_quantity,
            derived_quantity: quantity,
            reduction_reason: if quantity < original_quantity {
                Some("cash_cost_affordability".into())
            } else if exact_flatten {
                Some("exact_position_flatten".into())
            } else {
                (quantity == 0).then_some("quantity_tick_floor".to_string())
            },
        };
        if quantity == 0 {
            return Ok(TargetSizingOutcome::NotSubmitted { audit });
        }
        Ok(TargetSizingOutcome::Order {
            intent: ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
                event_id: format!("{}::submit", intent.intent_id),
                order_id: intent.intent_id,
                side,
                quantity,
                submitted_at: intent.submitted_at.clone(),
                activation: intent.activation,
                reference: intent.reference,
                time_in_force: intent.time_in_force,
            },
            audit,
        })
    }

    fn admit_unrecorded(
        &mut self,
        intent: ExplicitOrderIntent,
    ) -> Result<AdmissionReceipt, MatcherError> {
        self.admit_internal(intent, false, false)
    }
    fn admit_reduce_only_unrecorded(
        &mut self,
        intent: ExplicitOrderIntent,
    ) -> Result<AdmissionReceipt, MatcherError> {
        if !matches!(&self.account, AccountPolicy::Perpetual(_)) {
            return Err(MatcherError::AccountModelMismatch);
        }
        self.admit_internal(intent, true, false)
    }
    pub(crate) fn admit_conditional_cash_order(&mut self, intent: ExplicitOrderIntent) -> Result<AdmissionReceipt, MatcherError> {
        if !matches!(&self.account, AccountPolicy::Cash(_)) || self.journal.is_some() { return Err(MatcherError::AccountModelMismatch); }
        self.admit_internal(intent, false, true)
    }
    fn admit_internal(
        &mut self,
        intent: ExplicitOrderIntent,
        reduce_only: bool,
        conditional_cash: bool,
    ) -> Result<AdmissionReceipt, MatcherError> {
        if intent.event_id.is_empty() || intent.order_id.is_empty() {
            return Err(MatcherError::InvalidValue);
        }
        if intent.time_in_force != TimeInForce::IocMarket {
            return Err(MatcherError::UnsupportedTimeInForce);
        }
        self.validate_identity(&intent.reference.identity)?;
        if (matches!(&self.account, AccountPolicy::Perpetual(_))
            && (intent.submitted_at.effective_time < 0 || intent.activation.effective_time < 0))
            || intent.activation < intent.submitted_at
        {
            return Err(MatcherError::NotNextEligibleEvent);
        }
        if intent.reference.available_at > intent.submitted_at {
            return Err(MatcherError::ReferenceUnavailable);
        }
        if self.orders.contains_key(&intent.order_id) {
            return Err(MatcherError::InvalidValue);
        }
        if intent.cash_budget_limit_atoms.is_some_and(|budget| budget < 0) || (intent.cash_budget_limit_atoms.is_some() && (!matches!(&self.account,AccountPolicy::Cash(_)) || intent.side != Side::Buy)) { return Err(MatcherError::InvalidValue); }
        validate_positive_increment(intent.quantity, self.config.scales.quantity_increment)?;
        validate_positive_increment(intent.reference.price, self.config.scales.price_increment)?;
        let (reserved_buy_cash, reserved_sell_quantity, reserved_margin) = match &self.account {
            AccountPolicy::Cash(cash) if cash.wallet().stock_policy().map_err(MatcherError::Reducer)?.is_some() => {
                let policy=cash.wallet().stock_policy().map_err(MatcherError::Reducer)?.ok_or(MatcherError::AccountModelMismatch)?;
                let held=cash.position().quantity;
                let reducing=held!=0 && held.signum()!=if intent.side==Side::Buy {1}else{-1};
                if reducing && intent.quantity>held.checked_abs().ok_or(MatcherError::Reducer(ReducerError::Overflow))? {return Err(MatcherError::ReduceOnlyExceeded);}
                let price=effective_price(intent.reference.price,intent.side,self.cost_model.slippage.bps,self.config.scales.price_increment)?;
                let gross=price_quantity_to_money(price,intent.quantity,&self.config.scales).map_err(MatcherError::Reducer)?;
                let fee=fill_fee(price,intent.quantity,&self.config.scales,&self.cost_model.fee)?;
                let released=if reducing && held<0 {if intent.quantity==-held {cash.position().gross_basis}else{floor_mul_div_planning(cash.position().gross_basis,intent.quantity,-held)?}}else{0};
                let needed_cash=if intent.side==Side::Buy {gross.checked_add(fee).and_then(|v|v.checked_sub(released)).ok_or(MatcherError::Reducer(ReducerError::Overflow))?.max(0)}else{if reducing {0}else{fee}};
                let free=cash.wallet().free_cash().map_err(MatcherError::Reducer)?;
                let needed_margin=if reducing {0}else{policy.requirement(gross,false).map_err(MatcherError::Reducer)?.checked_add(fee).ok_or(MatcherError::Reducer(ReducerError::Overflow))?};
                let available=cash.wallet().equity().map_err(MatcherError::Reducer)?.checked_sub(policy.requirement(cash.wallet().gross_exposure().map_err(MatcherError::Reducer)?,false).map_err(MatcherError::Reducer)?).and_then(|v|v.checked_sub(self.global_reserved_margin().ok()?)).ok_or(MatcherError::Reducer(ReducerError::Overflow))?.max(0);
                if !conditional_cash && (needed_cash>free || needed_margin>available) {return Err(MatcherError::InsufficientAvailableMargin);}
                (needed_cash.min(free),0,needed_margin.min(available))
            },
            AccountPolicy::Cash(cash) => {
                let reserves = match intent.side {
                    Side::Buy => {
                        let execution_price = effective_price(
                            intent.reference.price,
                            intent.side,
                            self.cost_model.slippage.bps,
                            self.config.scales.price_increment,
                        )?;
                        let gross = price_quantity_to_money(
                            execution_price,
                            intent.quantity,
                            &self.config.scales,
                        )
                        .map_err(MatcherError::Reducer)?;
                        let fee = fill_fee(
                            execution_price,
                            intent.quantity,
                            &self.config.scales,
                            &self.cost_model.fee,
                        )?;
                        let reserve = gross
                            .checked_add(fee)
                            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                        let spendable = cash
                            .cash()
                            .checked_sub(self.global_reserved_buy_cash()?)
                            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                        if intent.cash_budget_limit_atoms.is_some_and(|budget|reserve > budget) { return Err(MatcherError::InsufficientAvailableCash); }
                        if reserve > spendable && !conditional_cash {
                            return Err(MatcherError::InsufficientAvailableCash);
                        }
                        (if conditional_cash { reserve.min(spendable.max(0)) } else { reserve }, 0)
                    }
                    Side::Sell => {
                        let available = cash
                            .position()
                            .quantity
                            .checked_sub(self.reserved_sell_quantity)
                            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                        if intent.quantity > available {
                            return Err(MatcherError::SellReservationExceeded);
                        }
                        (0, intent.quantity)
                    }
                };
                (reserves.0, reserves.1, 0)
            }
            AccountPolicy::Perpetual(account) => {
                let execution_price = effective_price(
                    intent.reference.price,
                    intent.side,
                    self.cost_model.slippage.bps,
                    self.config.scales.price_increment,
                )?;
                let fee = fill_fee(
                    execution_price,
                    intent.quantity,
                    &self.config.scales,
                    &self.cost_model.fee,
                )?;
                let state = account.snapshot().map_err(MatcherError::Perpetual)?;
                let reserve = if reduce_only {
                    let closes = (state.quantity > 0 && intent.side == Side::Sell)
                        || (state.quantity < 0 && intent.side == Side::Buy);
                    let already_reserved = self
                        .orders
                        .values()
                        .filter(|o| o.reduce_only && o.side == intent.side)
                        .try_fold(0_i64, |total, o| {
                            total
                                .checked_add(o.remaining()?)
                                .ok_or(MatcherError::Reducer(ReducerError::Overflow))
                        })?;
                    let available = state
                        .quantity
                        .checked_abs()
                        .and_then(|q| q.checked_sub(already_reserved))
                        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                    if !closes || intent.quantity > available {
                        return Err(MatcherError::ReduceOnlyExceeded);
                    }
                    fee
                } else {
                    if state.liquidation_required {
                        return Err(MatcherError::InsufficientAvailableMargin);
                    }
                    let required = account
                        .order_reserve(
                            intent.side,
                            intent.quantity,
                            execution_price,
                            fee,
                            intent.submitted_at.effective_time,
                        )
                        .map_err(MatcherError::Perpetual)?;
                    let available = state
                        .available_after_position_margin
                        .checked_sub(self.reserved_margin)
                        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                    if required > available {
                        return Err(MatcherError::InsufficientAvailableMargin);
                    }
                    required
                };
                (0, 0, reserve)
            }
        };
        let total_margin = self
            .reserved_margin
            .checked_add(reserved_margin)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        let acceptance_sequence = self.next_acceptance_sequence;
        let next_acceptance_sequence = acceptance_sequence
            .checked_add(1)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        let side = intent.side;
        let order_id = intent.order_id.clone();
        self.apply_reducer_event(&intent.event_id, &intent.submitted_at, |envelope| {
            ReducerEvent::AcceptedOrder {
                envelope,
                order_id: order_id.clone(),
                side,
                requested_quantity: intent.quantity,
                cash_budget_limit_atoms: intent.cash_budget_limit_atoms,
                order_metadata: intent.order_metadata.clone(),
            }
        })?;
        self.next_acceptance_sequence = next_acceptance_sequence;
        self.reserved_margin = total_margin;
        self.reserved_buy_cash = self
            .reserved_buy_cash
            .checked_add(reserved_buy_cash)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        self.reserved_sell_quantity = self
            .reserved_sell_quantity
            .checked_add(reserved_sell_quantity)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        self.orders.insert(
            order_id.clone(),
            OrderState {
                order_id: order_id.clone(),
                side,
                requested: intent.quantity,
                cash_budget_limit_atoms: intent.cash_budget_limit_atoms,
                cash_budget_spent_atoms: 0,
                filled: 0,
                canceled: 0,
                cancel_requested: false,
                activation: intent.activation,
                submitted: Some(intent.submitted_at.clone()),
                acceptance_sequence,
                reserved_buy_cash,
                reserved_sell_quantity,
                reserved_margin,
                reduce_only,
            },
        );
        self.sync_reservation()?;
        Ok(AdmissionReceipt {
            order_id,
            submitted_quantity: intent.quantity,
            accepted_quantity: intent.quantity,
            reserved_buy_cash,
            reserved_sell_quantity,
            acceptance_sequence,
            reserved_margin,
        })
    }

    fn request_cancel_unrecorded(
        &mut self,
        order_id: &str,
        event_id: &str,
        key: EventKey,
    ) -> Result<(), MatcherError> {
        let order = match self.orders.get(order_id).cloned() {
            Some(order) => order,
            None => {
                if self
                    .account
                    .terminal_order_known(order_id)
                    .map_err(MatcherError::Reducer)?
                {
                    return Err(MatcherError::TerminalOrder);
                } else {
                    return Err(MatcherError::UnknownOrder);
                }
            }
        };
        if order.remaining()? == 0 || order.cancel_requested {
            return Err(MatcherError::InvalidValue);
        }
        let id = order_id.to_string();
        self.apply_reducer_event(event_id, &key, |envelope| ReducerEvent::CancelRequested {
            envelope,
            order_id: id.clone(),
        })?;
        self.orders
            .get_mut(order_id)
            .ok_or(MatcherError::UnknownOrder)?
            .cancel_requested = true;
        Ok(())
    }

    fn acknowledge_cancel_unrecorded(
        &mut self,
        order_id: &str,
        event_id: &str,
        key: EventKey,
    ) -> Result<(), MatcherError> {
        let order = match self.orders.get(order_id).cloned() {
            Some(order) => order,
            None => {
                if self
                    .account
                    .terminal_order_known(order_id)
                    .map_err(MatcherError::Reducer)?
                {
                    return Err(MatcherError::TerminalOrder);
                } else {
                    return Err(MatcherError::UnknownOrder);
                }
            }
        };
        let remaining = order.remaining()?;
        if remaining == 0 || !order.cancel_requested {
            return Err(MatcherError::InvalidValue);
        }
        let id = order_id.to_string();
        self.apply_reducer_event(event_id, &key, |envelope| {
            ReducerEvent::CancelAcknowledged {
                envelope,
                order_id: id.clone(),
            }
        })?;
        let state = self
            .orders
            .get_mut(order_id)
            .ok_or(MatcherError::UnknownOrder)?;
        state.canceled = state
            .canceled
            .checked_add(remaining)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        self.reserved_buy_cash = self
            .reserved_buy_cash
            .checked_sub(state.reserved_buy_cash)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        self.reserved_sell_quantity = self
            .reserved_sell_quantity
            .checked_sub(state.reserved_sell_quantity)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        self.reserved_margin = self
            .reserved_margin
            .checked_sub(state.reserved_margin)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        state.reserved_margin = 0;
        state.reserved_buy_cash = 0;
        state.reserved_sell_quantity = 0;
        self.sync_reservation()?;
        if self.account.sink_snapshot().is_some() {
            self.orders.remove(order_id);
        }
        Ok(())
    }

    fn activate_unrecorded(
        &mut self,
        event: MatchingEvent,
    ) -> Result<ActivationOutcome, MatcherError> {
        self.activate_internal(event, false, None)
    }

    /// Consume an execution bar's own open as the outcome for orders activated
    /// at that same bar-open key. This transition is reserved for the explicit
    /// historical bar-open proxy; ordinary matching keeps strict-after timing.
    fn activate_next_bar_open_proxy_unrecorded(
        &mut self,
        event: MatchingEvent,
    ) -> Result<ActivationOutcome, MatcherError> {
        self.activate_internal(event, true, None)
    }

    /// A request-bound impact quote applies to this activation only. Prior
    /// reservations retain their reference quote, never the future fill price.
    pub(crate) fn activate_with_impact(&mut self, event: MatchingEvent, nano_bps: Atom)
        -> Result<ActivationOutcome, MatcherError> {
        self.ensure_journal_healthy()?;
        if self.journal.is_some() || !(0..10_000_000_000_000).contains(&nano_bps) {
            return Err(MatcherError::InvalidValue);
        }
        self.activate_internal(event, true, Some(nano_bps))
    }

    fn activate_internal(
        &mut self,
        event: MatchingEvent,
        allow_fill_at_activation: bool,
        impact: Option<Atom>,
    ) -> Result<ActivationOutcome, MatcherError> {
        let matching_domain = self.matching_domain_key(&event.event_id);
        let matching_payload = self.matching_payload(&event);
        if self.account.sink_snapshot().is_some() {
            match self
                .account
                .preflight_sink_identity(&matching_domain, &event.event_id, &matching_payload)
                .map_err(MatcherError::Reducer)?
            {
                crate::cash_quantity::cash_event_sink::SinkOutcome::DuplicateNoop => {
                    return Ok(ActivationOutcome {
                        fills: Vec::new(),
                        cancellations: Vec::new(),
                        consumed_capacity: 0,
                    })
                }
                crate::cash_quantity::cash_event_sink::SinkOutcome::Applied => {}
            }
        } else if let Some(previous) = self.seen_matching_events.get(&event.event_id) {
            return if previous == &event {
                self.sync_reservation()?;
        Ok(ActivationOutcome {
                    fills: Vec::new(),
                    cancellations: Vec::new(),
                    consumed_capacity: 0,
                })
            } else {
                Err(MatcherError::MatchingEventConflict)
            };
        }
        if let AccountPolicy::Perpetual(account) = &self.account {
            if self.seen_matching_events.len() >= account.event_limit() {
                return Err(MatcherError::Perpetual(
                    perpetual_account::Error::EventLimit,
                ));
            }
        }
        self.validate_matching_event_shape(&event)?;
        let capacity = event.capacity.as_ref().unwrap();
        let mut order_ids: Vec<String> = self
            .orders
            .values()
            .filter(|order| {
                order.remaining().unwrap_or(0) > 0
                    && (event.key > order.activation
                        || (allow_fill_at_activation && event.key == order.activation))
            })
            .map(|order| order.order_id.clone())
            .collect();
        let has_too_early = self.orders.values().any(|order| {
            order.remaining().unwrap_or(0) > 0
                && (event.key < order.activation
                    || (!allow_fill_at_activation && event.key == order.activation))
        });
        if order_ids.is_empty() && has_too_early {
            return Err(MatcherError::NotNextEligibleEvent);
        }
        order_ids.sort_by(|left, right| {
            let a = self.orders.get(left).unwrap();
            let b = self.orders.get(right).unwrap();
            a.acceptance_sequence
                .cmp(&b.acceptance_sequence)
                .then_with(|| left.cmp(right))
        });
        let mut capacity_left = capacity.quantity;
        let mut planning = self.account.planning()?;
        let mut planning_reserved_buy_cash = self.global_reserved_buy_cash()?;
        let mut planning_reserved_margin = self.global_reserved_margin()?;
        let mut plans: Vec<(String, Atom, Option<String>, Atom, Atom)> = Vec::new();
        for order_id in &order_ids {
            let order = self.orders.get(order_id).unwrap();
            let remaining = order.remaining()?;
            if capacity_left == 0 {
                plans.push((
                    order_id.clone(),
                    0,
                    Some("ioc_unfilled_remainder".to_string()),
                    0,
                    0,
                ));
                continue;
            }
            let allowed = remaining.min(capacity_left);
            let execution_price = effective_price_nano_bps(
                event.raw_price,
                order.side,
                impact.unwrap_or(self.cost_model.slippage.bps * 1_000_000_000),
                self.config.scales.price_increment,
            )?;
            let other_cash = planning_reserved_buy_cash
                .checked_sub(order.reserved_buy_cash)
                .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
            let other_margin = planning_reserved_margin
                .checked_sub(order.reserved_margin)
                .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
            let quantity = planning.affordable(
                order,
                allowed,
                execution_price,
                other_cash,
                other_margin,
                &self.config.scales,
                &self.cost_model.fee,
                event.key.effective_time,event.raw_price,
            )?;
            let reason = if quantity < allowed {
                Some(
                    if matches!(&self.account,AccountPolicy::Cash(a) if a.wallet().stock_policy().map_err(MatcherError::Reducer)?.is_some()) {
                        "stock_cash_or_margin_budget_exhausted"
                    } else if matches!(&self.account, AccountPolicy::Cash(_)) {
                        "cash_budget_exhausted"
                    } else if order.reduce_only {
                        "reduce_only_exhausted"
                    } else {
                        "margin_budget_exhausted"
                    }
                    .to_string(),
                )
            } else if quantity < remaining {
                Some("ioc_unfilled_remainder".to_string())
            } else {
                None
            };
            let fee = if quantity == 0 {
                0
            } else {
                fill_fee(
                    execution_price,
                    quantity,
                    &self.config.scales,
                    &self.cost_model.fee,
                )?
            };
            if quantity > 0 {
                planning.fill(
                    order.side,
                    quantity,
                    execution_price,
                    fee,
                    &self.config.scales,
                    &event.key,
                    order_id,
                )?;
            }
            planning_reserved_margin = planning_reserved_margin
                .checked_sub(order.reserved_margin)
                .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
            // Every eligible IOC order completes or cancels its remainder here.
            // Later orders can use all cash released by that terminal transition,
            // including stock-margin short-opening sells that reserve fees in reserved_buy_cash.
            planning_reserved_buy_cash = planning_reserved_buy_cash
                .checked_sub(order.reserved_buy_cash)
                .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
            capacity_left = capacity_left
                .checked_sub(quantity)
                .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
            plans.push((order_id.clone(), quantity, reason, execution_price, fee));
        }
        let mut staged_events = Vec::new();
        let mut staged_sequence = self.next_reducer_sequence.max(self.global_sequence());
        for (index, (order_id, quantity, reason, execution_price, fee)) in plans.iter().enumerate()
        {
            let order = self
                .orders
                .get(order_id)
                .ok_or(MatcherError::UnknownOrder)?;
            if *quantity > 0 {
                let sequence = staged_sequence.max(event.key.sequence);
                staged_sequence = sequence
                    .checked_add(1)
                    .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                let fill_event_id = format!("{}::fill::{}::{}", event.event_id, order_id, index);
                staged_events.push(ReducerEvent::Fill {
                    envelope: EventEnvelope {
                        event_id: fill_event_id.clone(),
                        effective_time: event.key.effective_time,
                        sequence,
                        identity: self.config.identity.clone(),
                    },
                    fill_id: fill_event_id,
                    order_id: order_id.clone(),
                    quantity: *quantity,
                    price: *execution_price,
                    fee: *fee,
                });
            }
            if reason.is_some() {
                let remaining = order
                    .remaining()?
                    .checked_sub(*quantity)
                    .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                if remaining > 0 {
                    if !order.cancel_requested {
                        let request_sequence = staged_sequence.max(event.key.sequence);
                        staged_sequence = request_sequence
                            .checked_add(1)
                            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                        staged_events.push(ReducerEvent::CancelRequested {
                            envelope: EventEnvelope {
                                event_id: format!("{}::cancel-request::{}", event.event_id, index),
                                effective_time: event.key.effective_time,
                                sequence: request_sequence,
                                identity: self.config.identity.clone(),
                            },
                            order_id: order_id.clone(),
                        });
                    }
                    let ack_sequence = staged_sequence.max(event.key.sequence);
                    staged_sequence = ack_sequence
                        .checked_add(1)
                        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                    staged_events.push(ReducerEvent::CancelAcknowledged {
                        envelope: EventEnvelope {
                            event_id: format!("{}::cancel-ack::{}", event.event_id, index),
                            effective_time: event.key.effective_time,
                            sequence: ack_sequence,
                            identity: self.config.identity.clone(),
                        },
                        order_id: order_id.clone(),
                    });
                }
            }
        }
        self.account
            .prevalidate_events(&staged_events, &self.orders)?;
        let mut fills = Vec::new();
        let mut cancellations = Vec::new();
        let mut consumed_capacity: Atom = 0;
        for (index, (order_id, quantity, reason, execution_price, fee)) in plans.iter().enumerate()
        {
            if *quantity > 0 {
                let fill_event_id = format!("{}::fill::{}::{}", event.event_id, order_id, index);
                let side = self.orders.get(order_id).unwrap().side;
                let account_receipt = self.apply_reducer_event_with_receipt(
                    &fill_event_id,
                    &event.key,
                    |envelope| ReducerEvent::Fill {
                        envelope,
                        fill_id: fill_event_id.clone(),
                        order_id: order_id.clone(),
                        quantity: *quantity,
                        price: *execution_price,
                        fee: *fee,
                    },
                )?;
                let gross =
                    price_quantity_to_money(*execution_price, *quantity, &self.config.scales)
                        .map_err(MatcherError::Reducer)?;
                let order = self
                    .orders
                    .get_mut(order_id)
                    .ok_or(MatcherError::UnknownOrder)?;
                if side == Side::Buy && order.cash_budget_limit_atoms.is_some() {
                    order.cash_budget_spent_atoms = order.cash_budget_spent_atoms.checked_add(gross).and_then(|total|total.checked_add(*fee)).ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                    if order.cash_budget_limit_atoms.is_some_and(|budget|order.cash_budget_spent_atoms>budget) { return Err(MatcherError::InvalidValue); }
                }
                order.filled = order
                    .filled
                    .checked_add(*quantity)
                    .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                if matches!(&self.account,AccountPolicy::Cash(a) if a.wallet().stock_policy().map_err(MatcherError::Reducer)?.is_some()) {
                    let margin_release=if order.remaining()?==0 {order.reserved_margin}else{floor_mul_div_planning(order.reserved_margin,*quantity,order.requested)?};
                    let cash_release=if order.remaining()?==0 {order.reserved_buy_cash}else{floor_mul_div_planning(order.reserved_buy_cash,*quantity,order.requested)?};
                    order.reserved_margin=order.reserved_margin.checked_sub(margin_release).ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                    self.reserved_margin=self.reserved_margin.checked_sub(margin_release).ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                    order.reserved_buy_cash=order.reserved_buy_cash.checked_sub(cash_release).ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                    self.reserved_buy_cash=self.reserved_buy_cash.checked_sub(cash_release).ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                } else if matches!(&self.account, AccountPolicy::Perpetual(_)) {
                    let release = if order.remaining()? == 0 {
                        order.reserved_margin
                    } else {
                        floor_mul_div_planning(order.reserved_margin, *quantity, order.requested)?
                    };
                    order.reserved_margin = order
                        .reserved_margin
                        .checked_sub(release)
                        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                    self.reserved_margin = self
                        .reserved_margin
                        .checked_sub(release)
                        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                } else if side == Side::Buy {
                    let total = gross
                        .checked_add(*fee)
                        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                    let release = if order.remaining()? == 0 {
                        order.reserved_buy_cash
                    } else {
                        order.reserved_buy_cash.min(total)
                    };
                    order.reserved_buy_cash = order
                        .reserved_buy_cash
                        .checked_sub(release)
                        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                    self.reserved_buy_cash = self
                        .reserved_buy_cash
                        .checked_sub(release)
                        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                } else {
                    order.reserved_sell_quantity = order
                        .reserved_sell_quantity
                        .checked_sub(*quantity)
                        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                    self.reserved_sell_quantity = self
                        .reserved_sell_quantity
                        .checked_sub(*quantity)
                        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                }
                if matches!(&self.account,AccountPolicy::Cash(a) if a.wallet().stock_policy().map_err(MatcherError::Reducer)?.is_some()) {self.sync_reservation()?;}
                consumed_capacity = consumed_capacity
                    .checked_add(*quantity)
                    .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                fills.push(AppliedFill {
                    order_id: order_id.clone(),
                    quantity: *quantity,
                    price: *execution_price,
                    account_receipt,
                });
            }
            if reason.is_some() {
                let remaining = self
                    .orders
                    .get(order_id)
                    .ok_or(MatcherError::UnknownOrder)?
                    .remaining()?;
                if remaining > 0 {
                    if !self
                        .orders
                        .get(order_id)
                        .ok_or(MatcherError::UnknownOrder)?
                        .cancel_requested
                    {
                        self.request_cancel_internal(
                            order_id,
                            &format!("{}::cancel-request::{}", event.event_id, index),
                            &event.key,
                        )?;
                    }
                    self.acknowledge_cancel_unrecorded(
                        order_id,
                        &format!("{}::cancel-ack::{}", event.event_id, index),
                        event.key.clone(),
                    )?;
                    cancellations.push(CancellationRecord {
                        order_id: order_id.clone(),
                        quantity: remaining,
                        reason: reason.clone().unwrap(),
                    });
                }
            }
        }
        if self.account.sink_snapshot().is_some() {
            self.account
                .record_sink_identity(&matching_domain, &event.event_id, &matching_payload)
                .map_err(MatcherError::Reducer)?;
            self.orders.retain(|_, order| {
                order
                    .remaining()
                    .map(|remaining| remaining > 0)
                    .unwrap_or(true)
            });
        } else {
            self.seen_matching_events
                .insert(event.event_id.clone(), event);
        }
        self.sync_reservation()?;
        Ok(ActivationOutcome {
            fills,
            cancellations,
            consumed_capacity,
        })
    }

    pub fn snapshot(&self) -> Result<MatcherSnapshot, MatcherError> {
        Ok(MatcherSnapshot {
            reducer: self.account.cash_snapshot()?,
            reserved_buy_cash: self.reserved_buy_cash,
            reserved_sell_quantity: self.reserved_sell_quantity,
        })
    }
    pub fn retention_memory_counts(&self) -> (usize, usize) {
        (self.orders.len(), self.seen_matching_events.len())
    }
    fn request_cancel_internal(
        &mut self,
        order_id: &str,
        event_id: &str,
        key: &EventKey,
    ) -> Result<(), MatcherError> {
        let order = self
            .orders
            .get(order_id)
            .cloned()
            .ok_or(MatcherError::UnknownOrder)?;
        if order.cancel_requested || order.remaining()? == 0 {
            return Err(MatcherError::InvalidValue);
        }
        let id = order_id.to_string();
        self.apply_reducer_event(event_id, key, |envelope| ReducerEvent::CancelRequested {
            envelope,
            order_id: id.clone(),
        })?;
        self.orders
            .get_mut(order_id)
            .ok_or(MatcherError::UnknownOrder)?
            .cancel_requested = true;
        Ok(())
    }
    pub(crate) fn apply_stock_action(&mut self, event_id: &str, key: &EventKey, action: crate::cash_quantity::cash_event_sink::CorporateActionPayloadV1) -> Result<(), MatcherError> {
        self.apply_reducer_event(event_id, key, |envelope| ReducerEvent::CorporateAction { envelope, action })
    }
    fn apply_reducer_event<F>(
        &mut self,
        event_id: &str,
        key: &EventKey,
        build: F,
    ) -> Result<(), MatcherError>
    where
        F: FnOnce(EventEnvelope) -> ReducerEvent,
    {
        self.apply_reducer_event_with_receipt(event_id, key, build)
            .map(|_| ())
    }
    fn apply_reducer_event_with_receipt<F>(
        &mut self,
        event_id: &str,
        key: &EventKey,
        build: F,
    ) -> Result<Option<perpetual_account::Receipt>, MatcherError>
    where
        F: FnOnce(EventEnvelope) -> ReducerEvent,
    {
        let sequence = self.next_reducer_sequence.max(key.sequence).max(self.global_sequence());
        let next_sequence = sequence
            .checked_add(1)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        let envelope = EventEnvelope {
            event_id: event_id.to_string(),
            effective_time: key.effective_time,
            sequence,
            identity: self.config.identity.clone(),
        };
        let event = build(envelope);
        let side = match &event {
            ReducerEvent::Fill { order_id, .. } => {
                self.orders.get(order_id).map(|order| order.side)
            }
            _ => None,
        };
        let receipt = self.account.apply(event, side)?;
        self.next_reducer_sequence = next_sequence;
        Ok(receipt)
    }
    fn matching_domain_key(&self, event_id: &str) -> String {
        format!(
            "{}:{}:{}:matching-event:{}",
            self.config.identity.execution_id,
            self.config.identity.candidate_id,
            self.config.identity.account_id,
            event_id
        )
    }
    fn matching_payload(&self, event: &MatchingEvent) -> String {
        format!(
            "id={};time={};seq={};raw={};capacity={:?};identity={:?}",
            event.event_id,
            event.key.effective_time,
            event.key.sequence,
            event.raw_price,
            event.capacity,
            event.identity
        )
    }
    fn validate_identity(&self, identity: &ReducerIdentity) -> Result<(), MatcherError> {
        if identity != &self.config.identity {
            Err(MatcherError::IdentityMismatch)
        } else {
            Ok(())
        }
    }
}

fn validate_positive_increment(value: Atom, increment: Atom) -> Result<(), MatcherError> {
    if value <= 0 || increment <= 0 || value % increment != 0 {
        Err(MatcherError::InvalidValue)
    } else {
        Ok(())
    }
}
fn validate_cost_model(cost: &DeterministicExecutionCost) -> Result<(), MatcherError> {
    if cost.fee.fixed_fee < 0 || cost.fee.notional_bps < 0 || cost.max_fills_per_order == 0 {
        return Err(MatcherError::InvalidFeeModel);
    }
    if cost.slippage.bps < 0 || cost.slippage.bps >= 10_000 {
        return Err(MatcherError::InvalidSlippageModel);
    }
    Ok(())
}

pub(crate) fn effective_price(
    raw_price: Atom,
    side: Side,
    slippage_bps: Atom,
    price_increment: Atom,
) -> Result<Atom, MatcherError> {
    effective_price_nano_bps(raw_price, side, slippage_bps.checked_mul(1_000_000_000)
        .ok_or(MatcherError::InvalidValue)?, price_increment)
}

pub(crate) fn effective_price_nano_bps(
    raw_price: Atom, side: Side, nano_bps: Atom, price_increment: Atom,
) -> Result<Atom, MatcherError> {
    const DENOM: i128 = 10_000_000_000_000;
    let factor = match side {
        Side::Buy => DENOM.checked_add(nano_bps as i128),
        Side::Sell => DENOM.checked_sub(nano_bps as i128),
    }
    .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
    let product = (raw_price as i128)
        .checked_mul(factor)
        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
    let adjusted = match side {
        Side::Buy => (product + DENOM - 1) / DENOM,
        Side::Sell => product / DENOM,
    };
    if price_increment <= 0 {
        return Err(MatcherError::InvalidValue);
    }
    let aligned = match side {
        Side::Buy => adjusted
            .checked_sub(1)
            .and_then(|value| value.checked_div(price_increment as i128))
            .and_then(|units| units.checked_add(1))
            .and_then(|units| units.checked_mul(price_increment as i128)),
        Side::Sell => adjusted
            .checked_div(price_increment as i128)
            .and_then(|units| units.checked_mul(price_increment as i128)),
    }
    .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
    let value =
        Atom::try_from(aligned).map_err(|_| MatcherError::Reducer(ReducerError::Overflow))?;
    validate_positive_increment(value, price_increment)?;
    Ok(value)
}

pub(crate) fn fill_fee(
    price: Atom,
    quantity: Atom,
    scales: &ScaleSpec,
    fee: &DeterministicFeeModel,
) -> Result<Atom, MatcherError> {
    let gross = price_quantity_to_money(price, quantity, scales).map_err(MatcherError::Reducer)?;
    let variable = round_half_even(
        (gross as i128)
            .checked_mul(fee.notional_bps as i128)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?,
        10_000,
    )
    .map_err(MatcherError::Reducer)?;
    fee.fixed_fee
        .checked_add(variable)
        .ok_or(MatcherError::Reducer(ReducerError::Overflow))
}

fn affordable_quantity(
    price: Atom,
    maximum: Atom,
    available_cash: Atom,
    scales: &ScaleSpec,
    fee: &DeterministicFeeModel,
) -> Result<Atom, MatcherError> {
    let increment = scales.quantity_increment;
    let units = maximum
        .checked_div(increment)
        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
    let mut low = 0_i64;
    let mut high = units;
    while low < high {
        let middle = low
            .checked_add(high)
            .and_then(|v| v.checked_add(1))
            .and_then(|v| v.checked_div(2))
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        let quantity = middle
            .checked_mul(increment)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        let gross =
            price_quantity_to_money(price, quantity, scales).map_err(MatcherError::Reducer)?;
        let total = gross
            .checked_add(fill_fee(price, quantity, scales, fee)?)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
        if total <= available_cash {
            low = middle;
        } else {
            high = middle - 1;
        }
    }
    low.checked_mul(increment)
        .ok_or(MatcherError::Reducer(ReducerError::Overflow))
}

fn floor_mul_div_planning(
    left: Atom,
    numerator: Atom,
    denominator: Atom,
) -> Result<Atom, MatcherError> {
    if denominator <= 0 || left < 0 || numerator < 0 {
        return Err(MatcherError::InvalidValue);
    }
    let product = (left as i128)
        .checked_mul(numerator as i128)
        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
    Atom::try_from(product / denominator as i128)
        .map_err(|_| MatcherError::Reducer(ReducerError::Overflow))
}

pub(crate) fn derive_quantity(
    delta_numerator: i128,
    delta_denominator: i128,
    price: Atom,
    scales: &ScaleSpec,
) -> Result<Atom, MatcherError> {
    if delta_numerator <= 0 || delta_denominator <= 0 || price <= 0 {
        return Ok(0);
    }
    derive_adjusted_quantity(delta_numerator, delta_denominator, price, scales, 0, None)
}

/// Blend the signed ideal quantity with actual holdings before rounding once to a tradable lot.
pub(crate) fn derive_adjusted_quantity(
    delta_numerator: i128, delta_denominator: i128, price: Atom, scales: &ScaleSpec,
    held: Atom, fraction: Option<&ExactWeight>,
) -> Result<Atom, MatcherError> {
    let overflow = || MatcherError::Reducer(ReducerError::Overflow);
    if delta_denominator <= 0 || price <= 0 { return Err(overflow()); }
    let source_scale = scales
        .price_scale
        .checked_add(scales.quantity_scale)
        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
    let (numerator, denominator) = if scales.money_scale >= source_scale {
        let factor = power10(scales.money_scale - source_scale)?;
        (
            delta_numerator,
            delta_denominator
                .checked_mul(price as i128)
                .and_then(|v| v.checked_mul(factor))
                .ok_or(MatcherError::Reducer(ReducerError::Overflow))?,
        )
    } else {
        let factor = power10(source_scale - scales.money_scale)?;
        (
            delta_numerator
                .checked_mul(factor)
                .ok_or(MatcherError::Reducer(ReducerError::Overflow))?,
            delta_denominator
                .checked_mul(price as i128)
                .ok_or(MatcherError::Reducer(ReducerError::Overflow))?,
        )
    };
    let (numerator, denominator) = if let Some(ratio) = fraction {
        let ideal = numerator.checked_mul(i128::from(ratio.numerator)).ok_or_else(overflow)?;
        let retained = i128::from(held).checked_mul(denominator)
            .and_then(|n| n.checked_mul(i128::from(ratio.denominator - ratio.numerator)))
            .ok_or_else(overflow)?;
        (ideal.checked_add(retained).ok_or_else(overflow)?,
         denominator.checked_mul(i128::from(ratio.denominator)).ok_or_else(overflow)?)
    } else { (numerator, denominator) };
    let raw_quantity = numerator
        .checked_div(denominator)
        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
    let increment = scales.quantity_increment as i128;
    let quantity = raw_quantity
        .checked_div(increment)
        .and_then(|v| v.checked_mul(increment))
        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
    Atom::try_from(quantity).map_err(|_| MatcherError::Reducer(ReducerError::Overflow))
}

fn power10(scale: u32) -> Result<i128, MatcherError> {
    let mut value = 1_i128;
    for _ in 0..scale {
        value = value
            .checked_mul(10)
            .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
    }
    Ok(value)
}

impl ExecutionMatcher {
 pub fn apply_cash_interest(&mut self, event_id: &str, key: EventKey, accrual: crate::idle_cash_interest::Accrual) -> Result<(), MatcherError> {
     self.apply_reducer_event(event_id, &key, |envelope| ReducerEvent::CashInterestAccrual { envelope, accrual })
 }
 pub fn apply_stock_borrow(&mut self,event_id:&str,key:EventKey,source:crate::cash_quantity::cash_event_sink::StockBorrowPayloadV1,quantity:i64,price:i64,fee:i64)->Result<(),MatcherError> {
  self.apply_reducer_event(event_id,&key,|envelope|ReducerEvent::StockBorrowFee{envelope,source,quantity,price,fee})
 }
}

#[cfg(test)]
mod r3_historical_raw_price_guard {
 use super::*;
 #[test]
 #[ignore = "requires env var R3_GRID_REQUESTS"]
 fn exact_saved_case01_first_open_grid_guard() {
  let request:serde_json::Value=serde_json::from_str(&std::fs::read_to_string(std::env::var("R3_GRID_REQUESTS").unwrap()).unwrap()).unwrap();
  let cfg=crate::perpetual_request_contract::decode(&request[0]["simulation"]["perpetual_execution_spec"]).unwrap().account;
  let raw=862531000000;
  let event=MatchingEvent {event_id:"saved-case01-execution_1m:BTCUSDT:1579431840000000000::open".into(),key:EventKey {effective_time:1579431780000000000,sequence:53166},raw_price:raw,capacity:Some(PriorCompletedCapacity {quantity:5787499,completed_at:EventKey{effective_time:1579431780000000000,sequence:53165},source_id:"saved-first-signal-sequence26582".into(),identity:cfg.identity.clone()}),identity:cfg.identity.clone()};
  assert_eq!(cfg.scales.price_increment,10000000);
  let matcher=ExecutionMatcher::create_perpetual_verification_journal(cfg.clone(),DeterministicExecutionCost::zero(),&"a".repeat(64)).unwrap();
  assert_eq!(matcher.validate_matching_event_shape(&event),Err(MatcherError::InvalidValue));
  assert_eq!(raw%cfg.scales.price_increment,1000000);
  let mut diagnostic=cfg;diagnostic.scales.price_increment=1000000;
  let exact=ExecutionMatcher::create_perpetual_verification_journal(diagnostic,DeterministicExecutionCost::zero(),&"a".repeat(64)).unwrap();
  exact.validate_matching_event_shape(&event).unwrap();
  let mut malformed=event;malformed.raw_price+=1;
  assert_eq!(exact.validate_matching_event_shape(&malformed),Err(MatcherError::InvalidValue));
 }

 #[test]
 fn stock_margin_short_sell_releases_fee_reservation_for_subsequent_buy_in_same_event() {
  let identity = ReducerIdentity {
   execution_id: "exec-sm".into(),
   candidate_id: "cand-sm".into(),
   account_id: "acct-sm".into(),
   strategy_id: "strat-sm".into(),
   base_currency: "USD".into(),
   instrument: "AAA".into(),
  };
  let scales = ScaleSpec {
   money_scale: 2,
   price_scale: 2,
   quantity_scale: 0,
   money_increment: 1,
   price_increment: 1,
   quantity_increment: 1,
  };
  // Initial cash = $30.00 (3_000 atoms); fixed fee = $10.00 (1_000 atoms), slippage = 100 bps.
  // Order 1: short-open Sell 1 @ raw $10.00 (effective $9.90, fee $10.00) -> reserves $10.00 fee in reserved_buy_cash.
  // Order 2: Buy 1 @ raw $10.00 (effective $10.10, fee $10.00) -> reserves $20.00 in reserved_buy_cash.
  // After Order 1 fills: cash = 3_000 + 990 - 1_000 = 2_990, restricted = 990.
  // For Order 2: cash_after = 2_990 - 1_010 - 1_000 = 980, restricted = 0.
  // With Order 1's $10.00 fee reservation properly released, other_cash = 0 -> 980 >= 0 (FILLS).
  // Without release, stale other_cash = 1_000 -> 980 - 1_000 = -20 < 0 (spurious cash exhaustion!).
  let config = ReducerConfig {
   scales: scales.clone(),
   initial_cash: 3_010,
   identity: identity.clone(),
  };
  let cost = DeterministicExecutionCost {
   fee: DeterministicFeeModel {
    fixed_fee: 1_000,
    notional_bps: 0,
   },
   slippage: DeterministicSlippageModel { bps: 100 },
   max_fills_per_order: 1,
  };
  let wallet = crate::cash_wallet::CashWallet::new(3_010, "USD".into(), &scales).unwrap();
  let policy = crate::stock_margin::StockMarginPolicy::parse(&serde_json::json!({
   "schema_version": "stock_margin_policy.v1",
   "initial_margin_ratio": 0.25,
   "maintenance_margin_ratio": 0.25,
   "short_sale_proceeds": "restricted",
   "short_borrow_rate_annual": 0.0,
   "borrow_day_count": 252,
   "borrow_clock": "held_short_each_financial_session_close",
   "borrow_availability": "assumed_available",
   "borrow_cost_status": "not_modeled_zero_input"
  }))
  .unwrap();
  wallet.enable_stock_margin(policy).unwrap();
  let mut matcher = ExecutionMatcher::new_with_cost(config, cost).unwrap();
  matcher.attach_shared_account(wallet, None).unwrap();
  matcher
   .apply_mark(
    "init-mark",
    EventKey {
     effective_time: 1,
     sequence: 1,
    },
    Some(1_000),
   )
   .unwrap();

  let ref_quote = ReferenceQuote {
   price: 1_000,
   available_at: EventKey {
    effective_time: 1,
    sequence: 1,
   },
   identity: identity.clone(),
  };
  let sell_ack = matcher
   .admit(ExplicitOrderIntent {
    event_id: "admit-sell".into(),
    order_id: "ord-sell".into(),
    side: Side::Sell,
    quantity: 1,
    submitted_at: EventKey {
     effective_time: 2,
     sequence: 2,
    },
    activation: EventKey {
     effective_time: 10,
     sequence: 10,
    },
    reference: ref_quote.clone(),
    time_in_force: TimeInForce::IocMarket,
    cash_budget_limit_atoms: None,
    order_metadata: None,
   })
   .unwrap();
  assert_eq!(sell_ack.reserved_buy_cash, 1_000);

  let buy_ack = matcher
   .admit(ExplicitOrderIntent {
    event_id: "admit-buy".into(),
    order_id: "ord-buy".into(),
    side: Side::Buy,
    quantity: 1,
    submitted_at: EventKey {
     effective_time: 3,
     sequence: 3,
    },
    activation: EventKey {
     effective_time: 10,
     sequence: 10,
    },
    reference: ref_quote,
    time_in_force: TimeInForce::IocMarket,
    cash_budget_limit_atoms: None,
    order_metadata: None,
   })
   .unwrap();
  assert_eq!(buy_ack.reserved_buy_cash, 2_010);

  let activation = matcher
   .activate(MatchingEvent {
    event_id: "match-11".into(),
    key: EventKey {
     effective_time: 11,
     sequence: 11,
    },
    raw_price: 1_000,
    capacity: Some(PriorCompletedCapacity {
     quantity: 10,
     completed_at: EventKey {
      effective_time: 9,
      sequence: 9,
     },
     source_id: "prior-bar".into(),
     identity: identity.clone(),
    }),
    identity,
   })
   .unwrap();
  assert_eq!(activation.fills.len(), 2, "both sell and buy must fill");
  assert_eq!(activation.fills[0].order_id, "ord-sell");
  assert_eq!(activation.fills[0].quantity, 1);
  assert_eq!(activation.fills[1].order_id, "ord-buy");
  assert_eq!(activation.fills[1].quantity, 1);
  assert!(activation.cancellations.is_empty());
  let snap = matcher.snapshot().unwrap();
  assert_eq!(snap.reserved_buy_cash, 0);
  assert_eq!(snap.reducer.cash, 990);
  assert_eq!(snap.reducer.position.quantity, 0);
 }
}
