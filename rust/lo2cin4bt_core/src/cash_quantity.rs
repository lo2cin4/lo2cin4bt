//! Pure, single-instrument cash/quantity reducer.
//!
//! This module is deliberately not wired into lib.rs in F3A. The integration
//! test includes it by path so that the reducer can be compiled independently.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
#[path = "cash_wallet.rs"]
pub mod cash_wallet;
use cash_wallet::CashWallet;

#[path = "cash_event_sink.rs"]
pub mod cash_event_sink;
use cash_event_sink::{
    CanonicalContext, CashEventSink, CashFinancialEventV1, SinkError, SinkOutcome,
};

/// Original reducer split quantity and cash-in-lieu accounting, shared with
/// saved-evidence readers so a partial share is never treated as pure profit.
pub(crate) fn verified_split_resolution(
    position_quantity: Atom, gross_basis: Atom, entry_fee_pool: Atom,
    action: &cash_event_sink::CorporateActionPayloadV1, scales: &ScaleSpec,
    margin_policy: impl Fn() -> Result<bool, ReducerError>,
) -> Result<(Atom,Atom,Atom,Atom), ReducerError> {
    if action.split_numerator <= 0 || action.split_denominator <= 0 {
        return Err(ReducerError::InvalidValue("split_ratio"));
    }
    let numerator = (position_quantity as Wide).checked_mul(action.split_numerator as Wide)
        .ok_or(ReducerError::Overflow)?;
    let divisor=action.split_denominator as Wide;
    let increment=scales.quantity_increment as Wide;
    let opted=action.simulation_resolution.as_ref();
    let quantity = if opted.is_some() {
        if position_quantity<0 {return Err(ReducerError::InvalidValue("split_cash_in_lieu_requires_long_only"));}
        narrow((numerator/divisor/increment).checked_mul(increment).ok_or(ReducerError::Overflow)?)?
    } else {
        if numerator % divisor!=0 {return Err(ReducerError::Precision("split_fraction_unresolved"));}
        let quantity=narrow(numerator/divisor)?;
        let grid_quantity=if margin_policy()? {quantity.checked_abs().ok_or(ReducerError::Overflow)?}else{quantity};
        ScaleSpec::divisible(grid_quantity,scales.quantity_increment,"split_quantity_grid")?;
        quantity
    };
    let remainder=numerator.checked_sub((quantity as Wide).checked_mul(divisor).ok_or(ReducerError::Overflow)?).ok_or(ReducerError::Overflow)?;
    let (credit,allocated_basis,allocated_fee)=if let Some(resolution)=opted {
        if resolution.policy!="simulated_cash_in_lieu_at_effective_open" || resolution.source_row_id!=action.source_row_id
            || resolution.price_scale!=scales.price_scale {
            return Err(ReducerError::InvalidValue("split_cash_in_lieu_resolution"));
        }
        validate_positive_increment(resolution.price_atoms,scales.price_increment,"split_cash_in_lieu_price")?;
        let product=(resolution.price_atoms as Wide).checked_mul(remainder).ok_or(ReducerError::Overflow)?;
        let source_scale=scales.price_scale.checked_add(scales.quantity_scale).ok_or(ReducerError::Overflow)?;
        let money_product=product.checked_mul(power10(scales.money_scale.checked_sub(source_scale).ok_or(ReducerError::Precision("split_cash_in_lieu_money_scale"))?)?).ok_or(ReducerError::Overflow)?;
        let money_divisor=divisor.checked_mul(scales.money_increment as Wide).ok_or(ReducerError::Overflow)?;
        let ticks=money_product/money_divisor;
        let half_up=(money_product%money_divisor).checked_mul(2).ok_or(ReducerError::Overflow)? >= money_divisor;
        let credit=narrow(ticks.checked_add(i128::from(half_up)).and_then(|ticks|ticks.checked_mul(scales.money_increment as Wide)).ok_or(ReducerError::Overflow)?)?;
        let basis=if numerator==0 {0} else {floor_mul_div(gross_basis,narrow(remainder)?,narrow(numerator)?)?};
        let fee=if numerator==0 {0} else {floor_mul_div(entry_fee_pool,narrow(remainder)?,narrow(numerator)?)?};
        (credit,basis,fee)
    } else {(0,0,0)};
    Ok((quantity,credit,allocated_basis,allocated_fee))
}

pub type Atom = i64;
type Wide = i128;
const MAX_SCALE: u32 = 9;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReducerError {
    InvalidScale(&'static str),
    InvalidIncrement(&'static str),
    InvalidValue(&'static str),
    Overflow,
    Precision(&'static str),
    ScopeMismatch(&'static str),
    Causality,
    EventConflict,
    DuplicateFillConflict,
    UnknownOrder,
    DuplicateOrder,
    UnknownFill,
    Overfill,
    OverSell,
    TerminalOrder,
    CancelAlreadyRequested,
    InvalidTransition(&'static str),
    NegativeCash,
    ZeroConsideration,
    MissingMark,
    Sink(SinkError),
    Poisoned(SinkError),
}
impl fmt::Display for ReducerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScaleSpec {
    pub money_scale: u32,
    pub price_scale: u32,
    pub quantity_scale: u32,
    pub money_increment: Atom,
    pub price_increment: Atom,
    pub quantity_increment: Atom,
}
impl ScaleSpec {
    pub fn validate(&self) -> Result<(), ReducerError> {
        for (name, scale) in [
            ("money_scale", self.money_scale),
            ("price_scale", self.price_scale),
            ("quantity_scale", self.quantity_scale),
        ] {
            if scale > MAX_SCALE {
                return Err(ReducerError::InvalidScale(name));
            }
        }
        for (name, increment) in [
            ("money_increment", self.money_increment),
            ("price_increment", self.price_increment),
            ("quantity_increment", self.quantity_increment),
        ] {
            if increment <= 0 {
                return Err(ReducerError::InvalidIncrement(name));
            }
        }
        let source_scale = self
            .price_scale
            .checked_add(self.quantity_scale)
            .ok_or(ReducerError::Overflow)?;
        if source_scale > self.money_scale {
            let denominator = power10(source_scale - self.money_scale)?;
            let product = (self.price_increment as Wide)
                .checked_mul(self.quantity_increment as Wide)
                .ok_or(ReducerError::Overflow)?;
            if product % denominator != 0 {
                return Err(ReducerError::Precision("price_quantity_increment"));
            }
        }
        Ok(())
    }
    fn divisible(value: Atom, increment: Atom, what: &'static str) -> Result<(), ReducerError> {
        if value < 0 || value % increment != 0 {
            return Err(ReducerError::Precision(what));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReducerIdentity {
    pub execution_id: String,
    pub candidate_id: String,
    pub account_id: String,
    pub strategy_id: String,
    pub base_currency: String,
    pub instrument: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReducerConfig {
    pub scales: ScaleSpec,
    pub initial_cash: Atom,
    pub identity: ReducerIdentity,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventEnvelope {
    pub event_id: String,
    pub effective_time: i64,
    pub sequence: u64,
    pub identity: ReducerIdentity,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(clippy::large_enum_variant, reason = "Keep the public variant payload type and its construction contract stable")]
pub enum ReducerEvent {
    CashInterestAccrual { envelope: EventEnvelope, accrual: crate::idle_cash_interest::Accrual },
    StockBorrowFee {envelope:EventEnvelope,source:cash_event_sink::StockBorrowPayloadV1,quantity:Atom,price:Atom,fee:Atom},
    AcceptedOrder {
        envelope: EventEnvelope,
        order_id: String,
        side: Side,
        requested_quantity: Atom,
        cash_budget_limit_atoms: Option<Atom>,
        order_metadata: Option<cash_event_sink::CashOrderMetadata>,
    },
    Fill {
        envelope: EventEnvelope,
        fill_id: String,
        order_id: String,
        quantity: Atom,
        price: Atom,
        fee: Atom,
    },
    CancelRequested {
        envelope: EventEnvelope,
        order_id: String,
    },
    CancelAcknowledged {
        envelope: EventEnvelope,
        order_id: String,
    },
    Mark {
        envelope: EventEnvelope,
        price: Option<Atom>,
    },
    CorporateAction {
        envelope: EventEnvelope,
        action: cash_event_sink::CorporateActionPayloadV1,
    },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyOutcome {
    Applied,
    DuplicateNoop,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lifecycle {
    Accepted,
    PartiallyFilled,
    Filled,
    Canceled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderSnapshot {
    pub order_id: String,
    pub side: Side,
    pub requested: Atom,
    pub filled: Atom,
    pub canceled: Atom,
    pub remaining: Atom,
    pub lifecycle: Lifecycle,
    pub cancel_requested: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PositionSnapshot {
    pub symbol: String,
    pub quantity: Atom,
    pub gross_basis: Atom,
    pub entry_fee_pool: Atom,
    pub realized: Atom,
    pub cycle_id: Option<u64>,
    pub closed_cycles: Vec<u64>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValuationSnapshot {
    Available {
        cash: Atom,
        market_value: Atom,
        unrealized: Atom,
        equity: Atom,
    },
    Unavailable {
        cash: Atom,
        reason: &'static str,
    },
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReducerSnapshot {
    pub closed_cycle_count: u64,
    pub stock_margin: Option<serde_json::Value>,
    pub cash: Atom,
    pub corporate_action_receivable_atoms: Atom,
    pub position: PositionSnapshot,
    pub orders: Vec<OrderSnapshot>,
    pub valuation: ValuationSnapshot,
    pub last_effective_time: Option<i64>,
    pub last_sequence: Option<u64>,
}

struct CashJournalState {
    cash: Atom,
    quantity: Atom,
    basis: i128,
    receivable: Atom,
    realized: Atom,
    market: Option<Atom>,
}

impl CashJournalState {
    fn valuation_adjustment(&self) -> i128 {
        self.market.map_or(0, |market| i128::from(market) - self.basis)
    }

    fn carrying_assets(&self) -> i128 {
        i128::from(self.receivable) + self.market.map_or(self.basis, i128::from)
    }
}

#[derive(Clone, Debug)]
struct OrderState {
    cash_budget_limit_atoms: Option<Atom>,
    order_metadata: Option<cash_event_sink::CashOrderMetadata>,
    side: Side,
    requested: Atom,
    filled: Atom,
    canceled: Atom,
    cancel_requested: bool,
}
impl OrderState {
    fn lifecycle(&self) -> Lifecycle {
        if self.canceled == self.requested {
            Lifecycle::Canceled
        } else if self.filled == self.requested {
            Lifecycle::Filled
        } else if self.filled > 0 {
            Lifecycle::PartiallyFilled
        } else {
            Lifecycle::Accepted
        }
    }
    fn remaining(&self) -> Result<Atom, ReducerError> {
        narrow(
            (self.requested as Wide)
                .checked_sub(self.filled as Wide)
                .and_then(|v| v.checked_sub(self.canceled as Wide))
                .ok_or(ReducerError::Overflow)?,
        )
    }
}
#[derive(Clone, Debug)]
struct PositionState {
    quantity: Atom,
    gross_basis: Atom,
    entry_fee_pool: Atom,
    realized: Atom,
    cycle_id: Option<u64>,
    next_cycle_id: u64,
    closed_cycles: Vec<u64>,
    closed_cycle_count: u64,
    last_closed_cycle: Option<u64>,
    mark: Option<Atom>,
}

#[derive(Clone, Debug)]
struct DividendReceivableRecord {
    amount: Atom, eligible_quantity: Atom, recognized_time: i64, settled: bool,
}
#[derive(Debug)]
pub struct CashQuantityReducer {
    config: ReducerConfig,
    cash: Atom,
    position: PositionState,
    orders: HashMap<String, OrderState>,
    seen_events: HashMap<String, ReducerEvent>,
    seen_fills: HashMap<String, ReducerEvent>,
    corporate_action_receivable_atoms: Atom,
    seen_corporate_actions: HashMap<String, cash_event_sink::CorporateActionPayloadV1>,
    stock_borrow_paid: Atom,
    stock_borrow_sessions: std::collections::HashSet<String>,
    dividend_receivables: HashMap<String, DividendReceivableRecord>,
    events: Vec<ReducerEvent>,
    last_effective_time: Option<i64>,
    last_sequence: Option<u64>,
    sink: Option<Arc<Mutex<CashEventSink>>>,
    wallet: CashWallet,
    poisoned: Option<SinkError>,
}

pub(crate) struct CashReducerCheckpoint {
    cash: Atom,
    position: PositionState,
    orders: HashMap<String, OrderState>,
    receivable: Atom,
    corporate_actions: HashMap<String, cash_event_sink::CorporateActionPayloadV1>,
    dividend_receivables: HashMap<String, DividendReceivableRecord>,
    stock_borrow_paid: Atom,
    already_borrowed_in_session: bool,
    last_effective_time: Option<i64>,
    last_sequence: Option<u64>,
    poisoned: Option<SinkError>,
}

impl CashQuantityReducer {
    pub(crate) fn cash_sink(&self) -> Option<Arc<Mutex<CashEventSink>>> {
        self.sink.clone()
    }

    pub(crate) fn basket_checkpoint(&self, wallet: &CashWallet, sink: &Arc<Mutex<CashEventSink>>,
        session: &str) -> Result<CashReducerCheckpoint, ReducerError> {
        if !self.wallet.same_wallet(wallet) || !self.sink.as_ref().is_some_and(|s| Arc::ptr_eq(s, sink)) {
            return Err(ReducerError::InvalidValue("basket_wallet_or_sink_mismatch"));
        }
        // In sink mode, the replay IDs live in SQLite. Only mutable account
        // fields and the current session's borrowed marker need undo state.
        Ok(CashReducerCheckpoint {
            cash: self.cash,
            position: self.position.clone(),
            orders: self.orders.clone(),
            receivable: self.corporate_action_receivable_atoms,
            corporate_actions: self.seen_corporate_actions.clone(),
            dividend_receivables: self.dividend_receivables.clone(),
            stock_borrow_paid: self.stock_borrow_paid,
            already_borrowed_in_session: self.stock_borrow_sessions.contains(session),
            last_effective_time: self.last_effective_time,
            last_sequence: self.last_sequence,
            poisoned: self.poisoned.clone(),
        })
    }

    pub(crate) fn restore_basket(&mut self, before: CashReducerCheckpoint, session: &str) {
        self.cash = before.cash;
        self.position = before.position;
        self.orders = before.orders;
        self.corporate_action_receivable_atoms = before.receivable;
        self.seen_corporate_actions = before.corporate_actions;
        self.dividend_receivables = before.dividend_receivables;
        self.stock_borrow_paid = before.stock_borrow_paid;
        if !before.already_borrowed_in_session {
            self.stock_borrow_sessions.remove(session);
        }
        self.last_effective_time = before.last_effective_time;
        self.last_sequence = before.last_sequence;
        self.poisoned = before.poisoned;
    }

    pub fn new(config: ReducerConfig) -> Result<Self, ReducerError> {
        config.scales.validate()?;
        if config.initial_cash < 0 {
            return Err(ReducerError::InvalidValue("initial_cash"));
        }
        ScaleSpec::divisible(
            config.initial_cash,
            config.scales.money_increment,
            "initial_cash",
        )?;
        if config.identity.execution_id.is_empty()
            || config.identity.candidate_id.is_empty()
            || config.identity.account_id.is_empty()
            || config.identity.strategy_id.is_empty()
            || config.identity.base_currency.is_empty()
            || config.identity.instrument.is_empty()
        {
            return Err(ReducerError::InvalidValue("identity"));
        }
        let cash = config.initial_cash;
        let wallet = CashWallet::new(cash, config.identity.base_currency.clone(), &config.scales)?;
        Ok(Self {
            config,
            cash,
            wallet,
            position: PositionState {
                quantity: 0,
                gross_basis: 0,
                entry_fee_pool: 0,
                realized: 0,
                cycle_id: None,
                next_cycle_id: 1,
                closed_cycles: Vec::new(),
                closed_cycle_count: 0,
                last_closed_cycle: None,
                mark: None,
            },
            orders: HashMap::new(),
            seen_events: HashMap::new(),
            seen_fills: HashMap::new(),
            corporate_action_receivable_atoms: 0,
            seen_corporate_actions: HashMap::new(), stock_borrow_paid:0,stock_borrow_sessions:std::collections::HashSet::new(),
            dividend_receivables: HashMap::new(),
            events: Vec::new(),
            last_effective_time: None,
            last_sequence: None,
            sink: None,
            poisoned: None,
        })
    }

    pub fn new_with_sink(config: ReducerConfig, sink: CashEventSink) -> Result<Self, ReducerError> {
        let context = CanonicalContext {
            model_key: "cash_quantity.v230".into(),
            source_key: "cash_quantity.reducer".into(),
            currency_key: config.identity.base_currency.clone(),
            cost_policy_key: "reducer.fee.input".into(),
            reservation_policy_key: "reducer.none".into(),
            account_state_key: format!("{}:{}", config.identity.account_id, config.initial_cash),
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
        let sink = sink
            .with_context_if_empty(context)
            .map_err(ReducerError::Sink)?;
        let mut reducer = Self::new(config)?;
        reducer.sink = Some(Arc::new(Mutex::new(sink)));
        Ok(reducer)
    }

    pub fn attach_shared_account(&mut self, wallet: CashWallet, sink: Option<Arc<Mutex<CashEventSink>>>) -> Result<(), ReducerError> {
        if self.last_sequence.is_some() || wallet.currency != self.config.identity.base_currency
            || wallet.money_scale != self.config.scales.money_scale || wallet.money_increment != self.config.scales.money_increment {
            return Err(ReducerError::InvalidValue("shared_wallet_identity_or_started"));
        }
        self.cash = wallet.cash();
        self.wallet = wallet;
        self.sink = sink;
        Ok(())
    }
    pub fn wallet(&self) -> &CashWallet { &self.wallet }
    pub(crate) fn position_mark(&self)->Option<Atom> {self.position.mark}
    pub(crate) fn config_scales(&self)->ScaleSpec {self.config.scales.clone()}
    fn lock_sink(sink: &Mutex<CashEventSink>) -> Result<std::sync::MutexGuard<'_, CashEventSink>, ReducerError> {
        sink.lock().map_err(|_| ReducerError::InvalidValue("sink_lock_poisoned"))
    }

    pub fn apply(&mut self, event: ReducerEvent) -> Result<ApplyOutcome, ReducerError> {
        self.apply_with_postings(event).map(|(outcome, _)| outcome)
    }

    pub(crate) fn apply_with_postings(
        &mut self, event: ReducerEvent,
    ) -> Result<(ApplyOutcome, Option<crate::unified_ledger::JournalEvent>), ReducerError> {
        if let Some(error) = self.poisoned.clone() {
            return Err(ReducerError::Poisoned(error));
        }
        self.validate_identity(event.envelope())?;
        if let ReducerEvent::CorporateAction { action, .. } = &event {
            if let Some(previous) = self.seen_corporate_actions.get(&action.source_action_id) {
                return if previous == action { Ok((ApplyOutcome::DuplicateNoop, None)) } else { Err(ReducerError::EventConflict) };
            }
        }
        let sink_event = self.sink.as_ref().map(|_| self.to_financial_event(&event));
        if let Some(sink) = self.sink.as_ref() {
            match Self::lock_sink(sink)?.preflight(sink_event.as_ref().expect("sink event")) {
                Ok(SinkOutcome::DuplicateNoop) => return Ok((ApplyOutcome::DuplicateNoop, None)),
                Ok(SinkOutcome::Applied) => {}
                Err(error) => {
                    return Err(Self::map_sink_error(
                        error,
                        matches!(event, ReducerEvent::Fill { .. }),
                    ))
                }
            }
        } else {
            if let Some(previous) = self.seen_events.get(event.envelope().event_id.as_str()) {
                return if previous == &event {
                    Ok((ApplyOutcome::DuplicateNoop, None))
                } else {
                    Err(ReducerError::EventConflict)
                };
            }
            if let ReducerEvent::Fill { fill_id, .. } = &event {
                if let Some(previous) = self.seen_fills.get(fill_id) {
                    return if previous == &event {
                        Ok((ApplyOutcome::DuplicateNoop, None))
                    } else {
                        Err(ReducerError::DuplicateFillConflict)
                    };
                }
            }
        }
        self.validate_causality(event.envelope())?;
        let before_cycle = self.position.cycle_id;
        let before_closed_count = self.position.closed_cycle_count;
        let before_realized = self.position.realized;
        self.cash = self.wallet.cash();
        let opening = self.cash_journal_state();
        let posted_cash = self.apply_non_duplicate(&event)?;
        let closing = self.cash_journal_state();
        let postings = self.reconcile_cash_operation(&event, posted_cash, &opening, &closing)?;
        self.wallet.sync(&self.config.identity.instrument, self.cash, closing.market,
            self.corporate_action_receivable_atoms, event.envelope().sequence)?;
        if self.wallet.stock_policy()?.is_some() {
            self.wallet.sync_stock_risk(&self.config.identity.instrument, if self.position.quantity<0 {self.position.gross_basis}else{0})?;
            self.wallet.sync_stock_borrow(&self.config.identity.instrument,self.stock_borrow_paid)?;
        }
        let display_projection = if self.sink.is_some() {
            Some(self.display_projection(
                &event,
                before_cycle,
                before_closed_count,
                before_realized,
                opening.cash,
            )?)
        } else {
            None
        };
        if let Some(sink) = self.sink.as_mut() {
            if let Err(error) = Self::lock_sink(sink)?.append_with_postings(
                sink_event.expect("sink event"),
                display_projection.as_ref(),
                postings.as_ref(),
                opening.cash != closing.cash || opening.quantity != closing.quantity
                    || opening.basis != closing.basis || opening.receivable != closing.receivable
                    || opening.realized != closing.realized
                    || opening.carrying_assets() != closing.carrying_assets()
                    || (matches!(event, ReducerEvent::Mark { .. }) && opening.market.is_none()
                        && closing.market.is_some()),
            ) {
                self.poisoned = Some(error.clone());
                return Err(ReducerError::Poisoned(error));
            }
        }
        self.last_effective_time = Some(event.envelope().effective_time);
        self.last_sequence = Some(event.envelope().sequence);
        if self.sink.is_none() {
            self.seen_events
                .insert(event.envelope().event_id.clone(), event.clone());
            if let ReducerEvent::Fill { fill_id, .. } = &event {
                self.seen_fills.insert(fill_id.clone(), event.clone());
            }
            self.events.push(event);
        } else {
            let terminal_ids: Vec<String> = self
                .orders
                .iter()
                .filter_map(|(id, order)| {
                    order
                        .remaining()
                        .ok()
                        .filter(|remaining| *remaining == 0)
                        .map(|_| id.clone())
                })
                .collect();
            self.orders.retain(|_, order| {
                order
                    .remaining()
                    .map(|remaining| remaining > 0)
                    .unwrap_or(true)
            });
            for order_id in terminal_ids {
                let domain_key = self.terminal_domain_key(&order_id);
                if let Some(sink) = self.sink.as_mut() {
                    if let Err(error) = Self::lock_sink(sink)?.append_identity(&domain_key, &order_id, "terminal") {
                        self.poisoned = Some(error.clone());
                        return Err(ReducerError::Poisoned(error));
                    }
                }
            }
        }
        Ok((ApplyOutcome::Applied, postings))
    }

    pub fn prevalidate_events(&self, events: &[ReducerEvent]) -> Result<(), ReducerError> {
        let mut staged_events: HashMap<String, ReducerEvent> = HashMap::new();
        let mut staged_fills: HashMap<String, ReducerEvent> = HashMap::new();
        let mut last_effective_time = self.last_effective_time;
        let mut last_sequence = self.last_sequence;
        for event in events {
            self.validate_identity(event.envelope())?;
            if let Some(sink) = self.sink.as_ref() {
                match Self::lock_sink(sink)?.preflight(&self.to_financial_event(event)) {
                    Ok(SinkOutcome::DuplicateNoop) => continue,
                    Ok(SinkOutcome::Applied) => {}
                    Err(error) => {
                        return Err(Self::map_sink_error(
                            error,
                            matches!(event, ReducerEvent::Fill { .. }),
                        ))
                    }
                }
            }
            let event_id = event.envelope().event_id.as_str();
            if let Some(previous) = self.seen_events.get(event_id) {
                if previous != event {
                    return Err(ReducerError::EventConflict);
                }
                continue;
            }
            if let Some(previous) = staged_events.get(event_id) {
                if previous != event {
                    return Err(ReducerError::EventConflict);
                }
                continue;
            }
            if let ReducerEvent::Fill { fill_id, .. } = event {
                if let Some(previous) = self.seen_fills.get(fill_id) {
                    if previous != event {
                        return Err(ReducerError::DuplicateFillConflict);
                    }
                    continue;
                }
                if let Some(previous) = staged_fills.get(fill_id) {
                    if previous != event {
                        return Err(ReducerError::DuplicateFillConflict);
                    }
                    continue;
                }
            }
            let envelope = event.envelope();
            if envelope.event_id.is_empty() {
                return Err(ReducerError::InvalidValue("event_envelope"));
            }
            if let (Some(previous_time), Some(previous_sequence)) =
                (last_effective_time, last_sequence)
            {
                if (envelope.effective_time, envelope.sequence)
                    <= (previous_time, previous_sequence)
                {
                    return Err(ReducerError::Causality);
                }
            }
            last_effective_time = Some(envelope.effective_time);
            last_sequence = Some(envelope.sequence);
            staged_events.insert(envelope.event_id.clone(), event.clone());
            if let ReducerEvent::Fill { fill_id, .. } = event {
                staged_fills.insert(fill_id.clone(), event.clone());
            }
        }
        Ok(())
    }

    pub fn cash(&self) -> Atom {
        self.wallet.cash()
    }
    pub fn position(&self) -> PositionSnapshot {
        PositionSnapshot {
            symbol: self.config.identity.instrument.clone(),
            quantity: self.position.quantity,
            gross_basis: self.position.gross_basis,
            entry_fee_pool: self.position.entry_fee_pool,
            realized: self.position.realized,
            cycle_id: self.position.cycle_id,
            closed_cycles: if self.sink.is_some() {
                Vec::new()
            } else {
                self.position.closed_cycles.clone()
            },
        }
    }
    pub fn order(&self, order_id: &str) -> Option<OrderSnapshot> {
        self.orders.get(order_id).map(|order| OrderSnapshot {
            order_id: order_id.to_string(),
            side: order.side,
            requested: order.requested,
            filled: order.filled,
            canceled: order.canceled,
            remaining: order.remaining().unwrap_or_default(),
            lifecycle: order.lifecycle(),
            cancel_requested: order.cancel_requested,
        })
    }
    pub fn events(&self) -> &[ReducerEvent] {
        &self.events
    }
    pub fn retention_memory_counts(&self) -> (usize, usize, usize, usize, u64) {
        (
            self.events.len(),
            self.seen_events.len(),
            self.seen_fills.len(),
            self.orders.len(),
            self.position.closed_cycle_count,
        )
    }
    pub fn sink_snapshot(&self) -> Option<cash_event_sink::SinkSnapshot> {
        self.sink.as_ref().and_then(|sink| sink.lock().ok().map(|guard| guard.snapshot()))
    }
    pub fn fail_next_sink_append_for_test(&mut self) {
        if let Some(sink) = self.sink.as_mut() {
            if let Ok(mut guard) = sink.lock() { guard.fail_next_append_for_test(); }
        }
    }
    pub fn terminal_order_known(&self, order_id: &str) -> Result<bool, ReducerError> {
        if let Some(error) = self.poisoned.clone() {
            return Err(ReducerError::Poisoned(error));
        }
        if let Some(sink) = self.sink.as_ref() {
            Self::lock_sink(sink)?.identity_known(&self.terminal_domain_key(order_id), order_id)
                .map_err(ReducerError::Sink)
        } else {
            Ok(false)
        }
    }
    pub fn preflight_sink_identity(
        &self,
        domain_key: &str,
        event_id: &str,
        payload: &str,
    ) -> Result<SinkOutcome, ReducerError> {
        if let Some(error) = self.poisoned.clone() {
            return Err(ReducerError::Poisoned(error));
        }
        Self::lock_sink(self.sink.as_ref().ok_or(ReducerError::InvalidValue("sink_required"))?)?
            .preflight_identity(domain_key, event_id, payload)
            .map_err(ReducerError::Sink)
    }
    pub fn record_sink_identity(
        &mut self,
        domain_key: &str,
        event_id: &str,
        payload: &str,
    ) -> Result<SinkOutcome, ReducerError> {
        if let Some(error) = self.poisoned.clone() {
            return Err(ReducerError::Poisoned(error));
        }
        let result = Self::lock_sink(self.sink.as_ref().ok_or(ReducerError::InvalidValue("sink_required"))?)?
            .append_identity(domain_key, event_id, payload);
        match result {
            Ok(result) => Ok(result),
            Err(error) => {
                self.poisoned = Some(error.clone());
                Err(ReducerError::Poisoned(error))
            }
        }
    }
    pub fn checked_snapshot(&self) -> Result<ReducerSnapshot, ReducerError> {
        if let Some(error) = self.poisoned.clone() { return Err(ReducerError::Poisoned(error)); }
        if let Some(sink) = &self.sink { drop(Self::lock_sink(sink)?); }
        Ok(self.snapshot())
    }
    pub fn snapshot(&self) -> ReducerSnapshot {
        ReducerSnapshot {
            closed_cycle_count: self.position.closed_cycle_count,
            stock_margin: self.wallet.stock_margin_snapshot().ok().flatten(),
            cash: self.cash(),
            corporate_action_receivable_atoms: self.corporate_action_receivable_atoms,
            position: self.position(),
            orders: self
                .orders
                .keys()
                .filter_map(|key| self.order(key))
                .collect(),
            valuation: self.valuation(),
            last_effective_time: self.last_effective_time,
            last_sequence: self.last_sequence,
        }
    }

    pub fn valuation(&self) -> ValuationSnapshot {
        if self.position.quantity == 0 {
            return ValuationSnapshot::Available {
                cash: self.cash(),
                market_value: 0,
                unrealized: 0,
                equity: match self.wallet.equity() {
                    Ok(value) => value,
                    Err(error) => return ValuationSnapshot::Unavailable { cash:self.cash(), reason:match error {ReducerError::InvalidValue(reason)=>reason,_=>"equity_overflow"} },
                },
            };
        }
        let Some(mark) = self.position.mark else {
            return ValuationSnapshot::Unavailable {
                cash: self.cash(),
                reason: "required_mark_unavailable",
            };
        };
        let market_value =
            match self.mark_value(mark) {
                Ok(value) => value,
                Err(_) => {
                    return ValuationSnapshot::Unavailable {
                        cash: self.cash(),
                        reason: "mark_precision_or_overflow",
                    }
                }
            };
        let cost = match add(self.position.gross_basis, self.position.entry_fee_pool) {
            Ok(value) => value,
            Err(_) => {
                return ValuationSnapshot::Unavailable {
                    cash: self.cash(),
                    reason: "basis_overflow",
                }
            }
        };
        let unrealized = match if self.position.quantity<0 && self.wallet.stock_policy().ok().flatten().is_some() {
            sub(self.position.gross_basis, market_value.checked_abs().unwrap_or(i64::MAX)).and_then(|v|sub(v,self.position.entry_fee_pool))
        } else {sub(market_value, cost)} {
            Ok(value) => value,
            Err(_) => {
                return ValuationSnapshot::Unavailable {
                    cash: self.cash(),
                    reason: "unrealized_overflow",
                }
            }
        };
        match self.wallet.equity() {
            Ok(equity) => ValuationSnapshot::Available {
                cash: self.cash(),
                market_value,
                unrealized,
                equity,
            },
            Err(error) => ValuationSnapshot::Unavailable {
                cash: self.cash(),
                reason: match error {ReducerError::InvalidValue(reason)=>reason,_=>"equity_overflow"},
            },
        }
    }

    pub(crate) fn position_market_value(&self) -> Option<Atom> {
        if self.position.quantity == 0 {
            Some(0)
        } else {
            self.position.mark.and_then(|mark| self.mark_value(mark).ok())
        }
    }

    pub(crate) fn receivable_atoms(&self) -> Atom {
        self.corporate_action_receivable_atoms
    }

    fn cash_journal_state(&self) -> CashJournalState {
        CashJournalState {
            cash: self.cash,
            quantity: self.position.quantity,
            basis: i128::from(self.position.gross_basis) * i128::from(self.position.quantity.signum()),
            receivable: self.corporate_action_receivable_atoms,
            realized: self.position.realized,
            market: self.position_market_value(),
        }
    }

    fn reconcile_cash_operation(
        &self,
        event: &ReducerEvent,
        posted_cash: Atom,
        opening: &CashJournalState,
        closing: &CashJournalState,
    ) -> Result<Option<crate::unified_ledger::JournalEvent>, ReducerError> {
        use crate::unified_ledger::{
            Book, ClosingBalance, EventKind, Journal, JournalEvent, OpeningBalance, Posting, Unit,
        };
        let expected_cash = i128::from(opening.cash) + i128::from(posted_cash);
        if expected_cash != i128::from(closing.cash) {
            return Err(ReducerError::InvalidValue("journal_cash_bridge"));
        }
        let ready = matches!(event, ReducerEvent::Mark { .. })
            && opening.market.is_none() && closing.market.is_some();
        let (kind, cash_offset, fee) = match event {
            ReducerEvent::Fill { fee, .. } => (EventKind::Fill, Book::Pnl, i128::from(*fee)),
            ReducerEvent::CashInterestAccrual { .. } => (EventKind::Interest, Book::InterestIncome, 0),
            ReducerEvent::StockBorrowFee { .. } => (EventKind::BorrowFee, Book::BorrowExpense, 0),
            ReducerEvent::CorporateAction { action, .. } if action.kind == "split" => {
                (EventKind::Transfer, Book::Pnl, 0)
            }
            ReducerEvent::CorporateAction { .. } => (EventKind::Dividend, Book::Pnl, 0),
            _ if ready => (EventKind::ValuationReady, Book::Pnl, 0),
            _ => (EventKind::Mark, Book::Pnl, 0),
        };
        let id = &self.config.identity;
        let money = Unit::Money(id.base_currency.clone());
        let realized = i128::from(opening.realized) - i128::from(closing.realized);
        // Individual deltas widen bounded i64 inputs before subtraction.
        // Split out fees and realized P&L from the residual P&L account.
        let pairs = [
            (money.clone(), Book::Cash, cash_offset, i128::from(posted_cash)),
            (money.clone(), Book::CostBasis, Book::Pnl, closing.basis - opening.basis),
            (money.clone(), Book::Receivable, Book::Pnl, i128::from(closing.receivable) - i128::from(opening.receivable)),
            (money.clone(), Book::MarkedAssets, Book::Pnl, closing.valuation_adjustment() - opening.valuation_adjustment()),
            (money.clone(), Book::ExecutionFee, Book::Pnl, fee),
            (money, Book::RealizedPnl, Book::Pnl, realized),
            (Unit::Quantity(id.instrument.clone()), Book::Position, Book::Counterparty,
                i128::from(closing.quantity) - i128::from(opening.quantity)),
        ];
        let mut postings = Vec::new();
        for (unit, book, opposite, atoms) in pairs {
            if atoms != 0 {
                postings.push(Posting { wallet: id.account_id.clone(), unit: unit.clone(), book, atoms });
                postings.push(Posting { wallet: id.account_id.clone(), unit, book: opposite,
                    atoms: atoms.checked_neg().ok_or(ReducerError::Overflow)? });
            }
        }
        if postings.is_empty() && !ready {
            return Ok(None);
        }
        let mut journal = Journal::new(std::collections::BTreeMap::from([(
            id.account_id.clone(), OpeningBalance { currency: id.base_currency.clone(),
                cash: i128::from(opening.cash), marked_assets: opening.carrying_assets() },
        )]), 1).map_err(|_| ReducerError::InvalidValue("journal_opening"))?;
        let envelope = event.envelope();
        let entry = JournalEvent { id: envelope.event_id.clone(), timestamp_ns: envelope.effective_time,
            sequence: envelope.sequence, kind, postings };
        journal.commit(std::slice::from_ref(&entry), &std::collections::BTreeMap::from([(
            id.account_id.clone(), ClosingBalance { cash: i128::from(closing.cash),
                equity: expected_cash + closing.carrying_assets() },
        )])).map_err(|_| ReducerError::InvalidValue("journal_conservation"))?;
        Ok(Some(entry))
    }

    fn apply_non_duplicate(&mut self, event: &ReducerEvent) -> Result<Atom, ReducerError> {
        match event {
            ReducerEvent::AcceptedOrder {
                order_id,
                side,
                requested_quantity,
                cash_budget_limit_atoms,
                order_metadata,
                ..
            } => {
                if self.orders.contains_key(order_id) {
                    return Err(ReducerError::DuplicateOrder);
                }
                if order_id.is_empty() {
                    return Err(ReducerError::InvalidValue("order_id"));
                }
                validate_positive_increment(
                    *requested_quantity,
                    self.config.scales.quantity_increment,
                    "requested_quantity",
                )?;
                self.orders.insert(
                    order_id.clone(),
                    OrderState {
                        cash_budget_limit_atoms: *cash_budget_limit_atoms,
                        order_metadata: order_metadata.clone(),
                        side: *side,
                        requested: *requested_quantity,
                        filled: 0,
                        canceled: 0,
                        cancel_requested: false,
                    },
                );
                Ok(0)
            }
            ReducerEvent::Fill {
                fill_id,
                order_id,
                quantity,
                price,
                fee,
                ..
            } => {
                if fill_id.is_empty() {
                    return Err(ReducerError::InvalidValue("fill_id"));
                }
                let order = match self.orders.get(order_id) {
                    Some(order) => order.clone(),
                    None => {
                        if self.terminal_order_known(order_id)? {
                            return Err(ReducerError::TerminalOrder);
                        } else {
                            return Err(ReducerError::UnknownOrder);
                        }
                    }
                };
                let remaining = order.remaining()?;
                if remaining == 0 {
                    return Err(ReducerError::Overfill);
                }
                validate_positive_increment(
                    *quantity,
                    self.config.scales.quantity_increment,
                    "fill_quantity",
                )?;
                if *quantity > remaining {
                    return Err(ReducerError::Overfill);
                }
                validate_positive_increment(
                    *price,
                    self.config.scales.price_increment,
                    "fill_price",
                )?;
                if *fee < 0 {
                    return Err(ReducerError::InvalidValue("fee"));
                }
                ScaleSpec::divisible(*fee, self.config.scales.money_increment, "fee")?;
                let consideration =
                    price_quantity_to_money(*price, *quantity, &self.config.scales)?;
                if self.wallet.stock_policy()?.is_some() {
                    self.apply_signed_fill(order.side,*quantity,consideration,*fee)?;
                } else {
                    match order.side {
                        Side::Buy => self.apply_buy(*quantity, consideration, *fee)?,
                        Side::Sell => self.apply_sell(*quantity, consideration, *fee)?,
                    }
                }
                let order = self.orders.get_mut(order_id).expect("order checked");
                order.filled = add(order.filled, *quantity)?;
                let amount = if order.side == Side::Buy { sub(0, consideration)? } else { consideration };
                sub(amount, *fee)
            }
            ReducerEvent::CancelRequested { order_id, .. } => {
                if !self.orders.contains_key(order_id) && self.terminal_order_known(order_id)? {
                    return Err(ReducerError::TerminalOrder);
                }
                let order = self
                    .orders
                    .get_mut(order_id)
                    .ok_or(ReducerError::UnknownOrder)?;
                if order.remaining()? == 0 {
                    return Err(ReducerError::TerminalOrder);
                }
                if order.cancel_requested {
                    return Err(ReducerError::CancelAlreadyRequested);
                }
                order.cancel_requested = true;
                Ok(0)
            }
            ReducerEvent::CancelAcknowledged { order_id, .. } => {
                if !self.orders.contains_key(order_id) && self.terminal_order_known(order_id)? {
                    return Err(ReducerError::TerminalOrder);
                }
                let order = self
                    .orders
                    .get_mut(order_id)
                    .ok_or(ReducerError::UnknownOrder)?;
                if order.remaining()? == 0 {
                    return Err(ReducerError::TerminalOrder);
                }
                if !order.cancel_requested {
                    return Err(ReducerError::InvalidTransition(
                        "cancel acknowledgement requires request",
                    ));
                }
                order.canceled = add(order.canceled, order.remaining()?)?;
                Ok(0)
            }
            ReducerEvent::CashInterestAccrual { envelope, accrual } => {
                if accrual.fixing_cutoff_ns >= envelope.effective_time
                    || accrual.principal_atoms != self.wallet.interest_principal()?
                    || accrual.interest_atoms != accrual.amount(self.config.scales.money_increment)? {
                    return Err(ReducerError::InvalidValue("idle_cash_interest_differs"));
                }
                let cash = add(self.cash, accrual.interest_atoms)?;
                if cash < 0 { return Err(ReducerError::NegativeCash); }
                self.cash = cash;
                Ok(accrual.interest_atoms)
            }
            ReducerEvent::StockBorrowFee {source,quantity,price,fee,..} => {
                let policy=self.wallet.stock_policy()?.ok_or(ReducerError::InvalidValue("stock_borrow_requires_margin"))?;
                if policy.borrow_bps==0 || self.position.quantity>=0 || *quantity!=self.position.quantity.checked_abs().ok_or(ReducerError::Overflow)? || self.position.mark!=Some(*price) || source.schema_version!="stock_borrow_source.v1" || source.source_row_id.is_empty() || source.session_label.is_empty() || self.stock_borrow_sessions.contains(&source.session_label) {return Err(ReducerError::InvalidValue("stock_borrow_contract"));}
                let expected=policy.borrow_fee(price_quantity_to_money(*price,*quantity,&self.config.scales)?,self.config.scales.money_increment)?;
                if *fee!=expected || *fee<=0 {return Err(ReducerError::InvalidValue("stock_borrow_fee_differs"));}
                let cash=sub(self.cash,*fee)?;if cash<0 {return Err(ReducerError::NegativeCash);}
                let paid=add(self.stock_borrow_paid,*fee)?;let realized=sub(self.position.realized,*fee)?;
                self.cash=cash;self.stock_borrow_paid=paid;self.position.realized=realized;self.stock_borrow_sessions.insert(source.session_label.clone());sub(0,*fee)
            }
            ReducerEvent::CorporateAction { action, envelope } => {
                if action.source_action_id.is_empty() || action.source_row_id.is_empty()
                    || (action.kind != "dividend_simulated_settlement" && action.eligible_quantity_atoms.parse::<Atom>().ok() != Some(self.position.quantity)) {
                    return Err(ReducerError::InvalidValue("corporate_action_identity_or_entitlement"));
                }
                let posted = match action.kind.as_str() {
                    "dividend_receivable" => {
                        if action.per_share_money_scale != self.config.scales.money_scale {
                            return Err(ReducerError::InvalidScale("dividend_per_share_money"));
                        }
                        let per_share = action.per_share_money_atoms.as_ref()
                            .and_then(|value| value.parse::<Atom>().ok())
                            .filter(|value| *value >= 0).ok_or(ReducerError::InvalidValue("dividend_per_share"))?;
                        let numerator = (per_share as Wide).checked_mul(self.position.quantity as Wide)
                            .ok_or(ReducerError::Overflow)?;
                        let amount = round_half_even(numerator, power10(self.config.scales.quantity_scale)?)?;
                        self.corporate_action_receivable_atoms = add(self.corporate_action_receivable_atoms, amount)?;
                        self.dividend_receivables.insert(action.source_action_id.clone(), DividendReceivableRecord {
                            amount, eligible_quantity:self.position.quantity, recognized_time:envelope.effective_time, settled:false,
                        });
                        0
                    },
                    "dividend_simulated_settlement" => {
                        let parent=action.parent_action_id.as_deref().ok_or(ReducerError::InvalidValue("settlement_parent"))?;
                        let meta=action.simulated_settlement.as_ref().ok_or(ReducerError::InvalidValue("settlement_policy"))?;
                        let record=self.dividend_receivables.get(parent).ok_or(ReducerError::InvalidValue("settlement_parent_missing"))?;
                        let original=self.seen_corporate_actions.get(parent).ok_or(ReducerError::InvalidValue("settlement_source_missing"))?;
                        if record.settled || original.source_row_id != action.source_row_id
                            || meta.schema_version != "simulated_dividend_settlement.v1"
                            || meta.settlement_source != "simulation_policy_not_provider_payment"
                            || !(1..=3660).contains(&meta.delay_calendar_days)
                            || meta.effective_time_ns != envelope.effective_time || envelope.effective_time < record.recognized_time
                            || meta.due_calendar_date.is_empty() || meta.effective_session_label < meta.due_calendar_date
                            || action.settlement_money_atoms.as_ref().is_some_and(|v|v.parse::<Atom>().ok()!=Some(record.amount)) {
                            return Err(ReducerError::InvalidValue("settlement_source_policy_or_state"));
                        }
                        let amount=record.amount;
                        let cash=add(self.cash,amount)?;
                        if cash<0 {return Err(ReducerError::NegativeCash);}
                        let receivable=sub(self.corporate_action_receivable_atoms,amount)?;
                        self.cash=cash;self.corporate_action_receivable_atoms=receivable;
                        self.dividend_receivables.get_mut(parent).expect("checked original entitlement").settled=true;
                        amount
                    },
                    "split" => {
                        if action.split_numerator <= 0 || action.split_denominator <= 0 {
                            return Err(ReducerError::InvalidValue("split_ratio"));
                        }
                        if self.orders.values().any(|order| order.remaining().unwrap_or(0) > 0) {
                            return Err(ReducerError::InvalidTransition("split_pending_order_unresolved"));
                        }
                        let (quantity,credit,allocated_basis,allocated_fee)=verified_split_resolution(
                            self.position.quantity,self.position.gross_basis,self.position.entry_fee_pool,
                            action,&self.config.scales,|| Ok(self.wallet.stock_policy()?.is_some()))?;
                        let mark = if let Some(mark) = self.position.mark {
                            let value = (mark as Wide).checked_mul(action.split_denominator as Wide)
                                .ok_or(ReducerError::Overflow)?;
                            let numerator = action.split_numerator as Wide;
                            let tick = self.config.scales.price_increment as Wide;
                            if value % (numerator * tick) != 0 {
                                if self.position.quantity != 0 {
                                    return Err(ReducerError::Precision("split_mark_grid"));
                                }
                                // A stale mark in old share units carries zero value on a flat book.
                                // The next real mark supplies the new grid; never round a held position.
                                None
                            } else {
                                Some(Atom::try_from(value / numerator).map_err(|_| ReducerError::Overflow)?)
                            }
                        } else { None };
                        let cash=add(self.cash,credit)?;
                        let basis=sub(self.position.gross_basis,allocated_basis)?;
                        let fee=sub(self.position.entry_fee_pool,allocated_fee)?;
                        let realized=add(self.position.realized,sub(sub(credit,allocated_basis)?,allocated_fee)?)?;
                        self.cash=cash;self.position.gross_basis=basis;self.position.entry_fee_pool=fee;self.position.realized=realized;
                        self.position.quantity = quantity;
                        self.position.mark = mark;
                        if quantity == 0 && self.position.cycle_id.is_some() {
                            self.close_active_cycle(false)?;
                        }
                        credit
                    },
                    _ => return Err(ReducerError::InvalidValue("corporate_action_kind")),
                };
                self.seen_corporate_actions.insert(action.source_action_id.clone(), action.clone());
                Ok(posted)
            }
            ReducerEvent::Mark { price, .. } => {
                if let Some(price) = price {
                    validate_positive_increment(
                        *price,
                        self.config.scales.price_increment,
                        "mark_price",
                    )?;
                }
                self.position.mark = *price;
                Ok(0)
            }
        }
    }


    fn close_active_cycle(&mut self, clear_mark: bool) -> Result<Option<u64>, ReducerError> {
        let Some(cycle) = self.position.cycle_id.take() else {
            return Ok(None);
        };
        self.position.closed_cycle_count = self
            .position
            .closed_cycle_count
            .checked_add(1)
            .ok_or(ReducerError::Overflow)?;
        self.position.last_closed_cycle = Some(cycle);
        if self.sink.is_none() {
            self.position.closed_cycles.push(cycle);
        }
        if clear_mark {
            self.position.mark = None;
        }
        Ok(Some(cycle))
    }

    fn mark_value(&self, mark:Atom)->Result<Atom,ReducerError> {
        if self.wallet.stock_policy()?.is_some() {crate::stock_margin::signed_value(mark,self.position.quantity,&self.config.scales)}
        else {price_quantity_to_money(mark,self.position.quantity,&self.config.scales)}
    }
    fn apply_signed_fill(&mut self,side:Side,quantity:Atom,gross:Atom,fee:Atom)->Result<(),ReducerError> {
        let before=self.position.quantity;
        let fill=crate::stock_margin::fill(self.cash,before,self.position.gross_basis,self.position.entry_fee_pool,side,quantity,gross,fee)?;
        if before==0 {
            let id=self.position.next_cycle_id;self.position.next_cycle_id=id.checked_add(1).ok_or(ReducerError::Overflow)?;self.position.cycle_id=Some(id);
        }
        self.cash=fill.cash;self.position.quantity=fill.quantity;self.position.gross_basis=fill.basis;self.position.entry_fee_pool=fill.fees;
        self.position.realized=add(self.position.realized,fill.realized_delta)?;
        if fill.closes_cycle {
            // Keep the last published causal mark for a separate opposite cycle.
            self.close_active_cycle(false)?
                .ok_or(ReducerError::InvalidValue("signed_cycle_missing"))?;
        }
        Ok(())
    }

    fn apply_buy(
        &mut self,
        quantity: Atom,
        consideration: Atom,
        fee: Atom,
    ) -> Result<(), ReducerError> {
        let debit = add(consideration, fee)?;
        if debit > self.cash {
            return Err(ReducerError::NegativeCash);
        }
        let new_cash = sub(self.cash, debit)?;
        let (new_next_cycle_id, new_cycle_id) = if self.position.quantity == 0 {
            let cycle = self.position.next_cycle_id;
            (
                cycle.checked_add(1).ok_or(ReducerError::Overflow)?,
                Some(cycle),
            )
        } else {
            (self.position.next_cycle_id, self.position.cycle_id)
        };
        let new_quantity = add(self.position.quantity, quantity)?;
        let new_gross_basis = add(self.position.gross_basis, consideration)?;
        let new_entry_fee_pool = add(self.position.entry_fee_pool, fee)?;
        self.cash = new_cash;
        self.position.next_cycle_id = new_next_cycle_id;
        self.position.cycle_id = new_cycle_id;
        self.position.quantity = new_quantity;
        self.position.gross_basis = new_gross_basis;
        self.position.entry_fee_pool = new_entry_fee_pool;
        Ok(())
    }

    fn apply_sell(
        &mut self,
        quantity: Atom,
        proceeds: Atom,
        fee: Atom,
    ) -> Result<(), ReducerError> {
        if quantity > self.position.quantity {
            return Err(ReducerError::OverSell);
        }
        let sold_basis = if quantity == self.position.quantity {
            self.position.gross_basis
        } else {
            floor_mul_div(self.position.gross_basis, quantity, self.position.quantity)?
        };
        let sold_entry_fee = if quantity == self.position.quantity {
            self.position.entry_fee_pool
        } else {
            floor_mul_div(
                self.position.entry_fee_pool,
                quantity,
                self.position.quantity,
            )?
        };
        let net_wide = (proceeds as Wide)
            .checked_sub(fee as Wide)
            .ok_or(ReducerError::Overflow)?;
        let cost = add(sold_basis, sold_entry_fee)?;
        let realized = narrow(
            net_wide
                .checked_sub(cost as Wide)
                .ok_or(ReducerError::Overflow)?,
        )?;
        let new_cash_wide = (self.cash as Wide)
            .checked_add(proceeds as Wide)
            .and_then(|value| value.checked_sub(fee as Wide))
            .ok_or(ReducerError::Overflow)?;
        if new_cash_wide < 0 {
            return Err(ReducerError::NegativeCash);
        }
        let new_cash = narrow(new_cash_wide)?;
        let new_quantity = sub(self.position.quantity, quantity)?;
        let new_gross_basis = sub(self.position.gross_basis, sold_basis)?;
        let new_entry_fee_pool = sub(self.position.entry_fee_pool, sold_entry_fee)?;
        let new_realized = narrow(
            (self.position.realized as Wide)
                .checked_add(realized as Wide)
                .ok_or(ReducerError::Overflow)?,
        )?;
        let closes_cycle = new_quantity == 0;
        self.cash = new_cash;
        self.position.quantity = new_quantity;
        self.position.gross_basis = if closes_cycle { 0 } else { new_gross_basis };
        self.position.entry_fee_pool = if closes_cycle { 0 } else { new_entry_fee_pool };
        self.position.realized = new_realized;
        if closes_cycle && self.position.cycle_id.is_some() {
            self.close_active_cycle(true)?;
        }
        Ok(())
    }

    fn display_projection(
        &self,
        event: &ReducerEvent,
        before_cycle: Option<u64>,
        before_closed_count: u64,
        before_realized: Atom,
        before_cash: Atom,
    ) -> Result<serde_json::Value, ReducerError> {
        let financial = self.to_financial_event(event);
        let closed = self.position.closed_cycle_count > before_closed_count;
        let order_id = match event {
            ReducerEvent::AcceptedOrder { order_id, .. }
            | ReducerEvent::Fill { order_id, .. }
            | ReducerEvent::CancelRequested { order_id, .. }
            | ReducerEvent::CancelAcknowledged { order_id, .. } => Some(order_id),
            _ => None,
        };
        let order = order_id.and_then(|id| self.orders.get(id).map(|order| (id, order)));
        let realized_delta = self
            .position
            .realized
            .checked_sub(before_realized)
            .ok_or(ReducerError::Overflow)?;
        let cash_delta = self
            .cash
            .checked_sub(before_cash)
            .ok_or(ReducerError::Overflow)?;
        let remaining = order.map(|(_, state)| state.remaining()).transpose()?;
        let valuation = match self.valuation() {
            ValuationSnapshot::Available {
                cash,
                market_value,
                unrealized,
                equity,
            } => serde_json::json!({"available":true,
                "cash_atoms":cash.to_string(),"receivable_atoms":self.corporate_action_receivable_atoms.to_string(),"market_value_atoms":market_value.to_string(),"unrealized_pnl_atoms":unrealized.to_string(),"equity_atoms":equity.to_string()}),
            ValuationSnapshot::Unavailable { reason, .. } => {
                serde_json::json!({"available":false,"unrealized_pnl_atoms":null,"reason":reason})
            }
        };
        let mut projection=serde_json::json!({"schema_version":"cash_execution_projection.v1","account_scope":"shared_candidate_wallet","event_id":financial.event_id,
            "event_kind":financial.event_kind,"event_time_ns":financial.effective_time_decimal,"sequence_decimal":financial.sequence_decimal,
            "instrument":self.config.identity.instrument,"currency":self.config.identity.base_currency,
            "money_scale":self.config.scales.money_scale,"price_scale":self.config.scales.price_scale,"quantity_scale":self.config.scales.quantity_scale,"valuation":valuation,
            "order_id":order_id,"fill_id":financial.fill_id,"fee_atoms":financial.fee_decimal,
            "side":financial.side,"quantity_atoms":financial.quantity_decimal,"price_atoms":financial.price_decimal,
            "cycle_id":before_cycle.or(self.position.cycle_id).map(|id|id.to_string()),
            "active_cycle_id":self.position.cycle_id.map(|id|id.to_string()),
            "closed_cycle_id":if closed {self.position.last_closed_cycle.map(|id|id.to_string())} else {None},
            "completed":closed,"realized_delta_atoms":realized_delta.to_string(),"cash_delta_atoms":cash_delta.to_string(),
            "cash_atoms":self.cash().to_string(),"position_quantity_atoms":self.position.quantity.to_string(),
            "position_basis_atoms":self.position.gross_basis.to_string(),"entry_fee_pool_atoms":self.position.entry_fee_pool.to_string(),
            "realized_pnl_atoms":self.position.realized.to_string(),
            "order":order.map(|(id,state)|serde_json::json!({"order_id":id,"side":format!("{:?}",state.side),
                "requested_quantity_atoms":state.requested.to_string(),"filled_quantity_atoms":state.filled.to_string(),
                "canceled_quantity_atoms":state.canceled.to_string(),"remaining_quantity_atoms":remaining.map(|value|value.to_string()),
                "cancel_requested":state.cancel_requested,"state":format!("{:?}",state.lifecycle())}))});
        if let Some(margin)=self.wallet.stock_margin_snapshot()? {projection["stock_margin"]=margin;}
        Ok(projection)
    }

    fn to_financial_event(&self, event: &ReducerEvent) -> CashFinancialEventV1 {
        let envelope = event.envelope();
        let (event_kind, side, quantity, price, fee, fill_id, order_id) = match event {
            ReducerEvent::AcceptedOrder {
                order_id,
                side,
                requested_quantity,
                ..
            } => (
                "accepted_order",
                format!("{side:?}"),
                *requested_quantity,
                0,
                0,
                None,
                Some(order_id.clone()),
            ),
            ReducerEvent::Fill {
                order_id,
                quantity,
                price,
                fee,
                fill_id,
                ..
            } => {
                let side = self
                    .orders
                    .get(order_id)
                    .map(|order| format!("{:?}", order.side))
                    .unwrap_or_default();
                (
                    "fill",
                    side,
                    *quantity,
                    *price,
                    *fee,
                    Some(fill_id.clone()),
                    Some(order_id.clone()),
                )
            }
            ReducerEvent::CancelRequested { order_id, .. } => {
                let (side, quantity) = self.orders.get(order_id).map(|order|(format!("{:?}",order.side),order.remaining().unwrap_or(0))).unwrap_or_default();
                ("cancel_requested", side, quantity, 0, 0, None, Some(order_id.clone()))
            }
            ReducerEvent::CancelAcknowledged { order_id, .. } => {
                let (side, quantity) = self.orders.get(order_id).map(|order|(format!("{:?}",order.side),if order.canceled>0 {order.canceled} else {order.remaining().unwrap_or(0)})).unwrap_or_default();
                ("cancel_acknowledged", side, quantity, 0, 0, None, Some(order_id.clone()))
            }
            ReducerEvent::CashInterestAccrual { .. } => ("cash_interest_accrual", String::new(), 0, 0, 0, None, None),
            ReducerEvent::StockBorrowFee {quantity,price,fee,..} => ("stock_borrow_fee",String::new(),*quantity,*price,*fee,None,None),
            ReducerEvent::CorporateAction { .. } => ("corporate_action", String::new(), 0, 0, 0, None, None),
            ReducerEvent::Mark { price, .. } => (
                "mark",
                String::new(),
                0,
                price.unwrap_or_default(),
                0,
                None,
                None,
            ),
        };
        let scope_key = format!(
            "{}:{}:{}",
            envelope.identity.execution_id,
            envelope.identity.candidate_id,
            envelope.identity.account_id
        );
        CashFinancialEventV1 {
            idle_cash_interest: match event {
                ReducerEvent::CashInterestAccrual { accrual, .. } => Some(accrual.clone()),
                _ => None,
            },
            stock_borrow:match event {ReducerEvent::StockBorrowFee{source,..}=>Some(source.clone()),_=>None},
            schema: cash_event_sink::CANONICAL_SCHEMA.to_string(),
            scope_key: scope_key.clone(),
            domain_key: format!("{scope_key}:event:{}", envelope.event_id),
            event_id: envelope.event_id.clone(),
            effective_time_decimal: envelope.effective_time.to_string(),
            sequence_decimal: envelope.sequence.to_string(),
            event_kind: event_kind.to_string(),
            instrument: Some(self.config.identity.instrument.clone()),
            side,
            quantity_decimal: quantity.to_string(),
            price_decimal: price.to_string(),
            fee_decimal: fee.to_string(),
            fill_id,
            order_id: order_id.clone(),
            cash_budget_limit_atoms: match event { ReducerEvent::AcceptedOrder { cash_budget_limit_atoms, .. } => *cash_budget_limit_atoms, _ => order_id.as_ref().and_then(|id|self.orders.get(id)).and_then(|state|state.cash_budget_limit_atoms) },
            order_metadata: match event { ReducerEvent::AcceptedOrder { order_metadata, .. } => order_metadata.clone(), _ => order_id.as_ref().and_then(|id|self.orders.get(id)).and_then(|state|state.order_metadata.clone()) },
            corporate_action: match event { ReducerEvent::CorporateAction { action, .. } => {
                let mut payload=action.clone();
                if action.kind=="dividend_simulated_settlement" {
                    if let Some(record)=action.parent_action_id.as_deref().and_then(|parent|self.dividend_receivables.get(parent)) {
                        payload.settlement_money_atoms=Some(record.amount.to_string());
                        payload.eligible_quantity_atoms=record.eligible_quantity.to_string();
                    }
                }
                Some(payload)
            }, _ => None },
        }
    }

    fn terminal_domain_key(&self, order_id: &str) -> String {
        format!(
            "{}:{}:{}:terminal-order:{}",
            self.config.identity.execution_id,
            self.config.identity.candidate_id,
            self.config.identity.account_id,
            order_id
        )
    }

    fn map_sink_error(error: SinkError, fill: bool) -> ReducerError {
        match error {
            SinkError::Stage {
                code: "event_id_conflict",
                ..
            } if fill => ReducerError::DuplicateFillConflict,
            SinkError::Stage {
                code: "event_id_conflict",
                ..
            } => ReducerError::EventConflict,
            SinkError::Stage { .. } => ReducerError::Sink(error),
        }
    }

    fn validate_identity(&self, envelope: &EventEnvelope) -> Result<(), ReducerError> {
        let expected = &self.config.identity;
        let actual = &envelope.identity;
        if actual.execution_id != expected.execution_id {
            return Err(ReducerError::ScopeMismatch("execution_id"));
        }
        if actual.candidate_id != expected.candidate_id {
            return Err(ReducerError::ScopeMismatch("candidate_id"));
        }
        if actual.account_id != expected.account_id {
            return Err(ReducerError::ScopeMismatch("account_id"));
        }
        if actual.strategy_id != expected.strategy_id {
            return Err(ReducerError::ScopeMismatch("strategy_id"));
        }
        if actual.base_currency != expected.base_currency {
            return Err(ReducerError::ScopeMismatch("base_currency"));
        }
        if actual.instrument != expected.instrument {
            return Err(ReducerError::ScopeMismatch("instrument"));
        }
        Ok(())
    }

    fn validate_causality(&self, envelope: &EventEnvelope) -> Result<(), ReducerError> {
        if let Some(last_time) = self.last_effective_time {
            let last_sequence = self.last_sequence.expect("time and sequence are paired");
            if (envelope.effective_time, envelope.sequence) <= (last_time, last_sequence) {
                return Err(ReducerError::Causality);
            }
        }
        if envelope.event_id.is_empty() {
            return Err(ReducerError::InvalidValue("event_envelope"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod financial_event_contract_tests {
    use super::{
        CashQuantityReducer, EventEnvelope, ReducerConfig, ReducerEvent, ReducerIdentity,
        ScaleSpec, Side,
    };

    fn reducer() -> CashQuantityReducer {
        CashQuantityReducer::new(ReducerConfig {
            scales: ScaleSpec {
                money_scale: 2,
                price_scale: 2,
                quantity_scale: 0,
                money_increment: 1,
                price_increment: 1,
                quantity_increment: 1,
            },
            initial_cash: 1_000_000,
            identity: ReducerIdentity {
                execution_id: "exec-1".into(),
                candidate_id: "candidate-1".into(),
                account_id: "account-1".into(),
                strategy_id: "strategy-1".into(),
                base_currency: "USD".into(),
                instrument: "SPY".into(),
            },
        })
        .unwrap()
    }


    #[test]
    fn r1_share_units_tail_capacity_and_fractional_resolution() {
        use super::{ReducerError,ValuationSnapshot,ApplyOutcome};
        use crate::market_data_kernel::stock_share_units::{factor,financial_rows,capacity_atoms,price_atoms,ShareFactor};
        let mut rows=std::collections::BTreeMap::new();
        for (date,split,scope) in [("2024-01-02",0.0,"execution_parent"),("2024-01-03",2.0,"execution_parent"),("2024-01-04",0.5,"execution_parent"),("2024-01-05",2.0,"basis_tail")] {
            let row=crate::market_data_kernel::StockBasisRow {source_row_id:date.into(),symbol:"A".into(),session_label:date.into(),scope:scope.into(),
                quote_open:10.0,quote_high:11.0,quote_low:9.0,quote_close:10.0,quote_volume:100.0,adj_close:Some(8.0),dividends:Some(if split==0.0 {0.5} else {0.0}),stock_splits:Some(split),source_basis:"provider_split_adjusted".into(),basis_asof:"2024-01-05T23:00:00Z".into()};
            rows.insert(date.to_string(),row);
        }
        let policy=serde_json::json!({"schema_version":"stock_price_basis_policy.v3","provider_quote_basis":"provider_split_adjusted","execution_transform":"restore_historical_share_units","source_unit_policy":"split_adjusted_prices_dividends_volume_to_asof.v1","derived_price_normalization":"simulation_price_grid_half_up.v1","basis_asof":"2024-01-05T23:00:00Z"});
        assert_eq!(factor(&rows,"A","2024-01-02","2024-01-05T23:00:00Z").unwrap(),ShareFactor{numerator:2,denominator:1});
        assert_eq!(factor(&rows,"A","2024-01-03","2024-01-05T23:00:00Z").unwrap(),ShareFactor{numerator:1,denominator:1});
        assert_eq!(factor(&rows,"A","2024-01-04","2024-01-05T23:00:00Z").unwrap(),ShareFactor{numerator:2,denominator:1});
        let mut config=reducer().config.clone();config.scales=ScaleSpec {price_scale:3,quantity_scale:6,money_scale:9,price_increment:1,quantity_increment:1,money_increment:1};config.initial_cash=1_000_000_000_000;
        let derived=financial_rows(&rows,&policy,&config.scales).unwrap();
        assert_eq!(derived["2024-01-02"].quote_close,20.0);assert_eq!(derived["2024-01-02"].quote_volume,50.0);assert_eq!(derived["2024-01-02"].dividends,Some(1.0));
        assert_eq!(derived["2024-01-02"].adj_close,rows["2024-01-02"].adj_close);assert_eq!(rows["2024-01-02"].quote_close,10.0);
        assert_eq!(capacity_atoms(100.0,ShareFactor{numerator:1,denominator:1},6,1).unwrap(),100_000_000);
        assert_eq!(capacity_atoms(100.0,ShareFactor{numerator:2,denominator:1},6,1).unwrap(),50_000_000);
        assert_eq!(price_atoms(10.0005,ShareFactor{numerator:1,denominator:1},3,1).unwrap(),10_001);
        let mut missing=rows.clone();missing.get_mut("2024-01-05").unwrap().stock_splits=None;assert!(factor(&missing,"A","2024-01-02","2024-01-05T23:00:00Z").is_err());
        let mut account=CashQuantityReducer::new(config).unwrap();
        account.apply(ReducerEvent::AcceptedOrder {envelope:envelope("buy",1),order_id:"buy".into(),side:Side::Buy,requested_quantity:3,cash_budget_limit_atoms:None,order_metadata:None}).unwrap();
        account.apply(ReducerEvent::Fill {envelope:envelope("fill",2),order_id:"buy".into(),fill_id:"fill".into(),quantity:3,price:10_000,fee:7}).unwrap();
        account.apply(ReducerEvent::Mark {envelope:envelope("mark",3),price:Some(10_000)}).unwrap();
        let before=account.snapshot();
        let mut action:super::cash_event_sink::CorporateActionPayloadV1=serde_json::from_value(serde_json::json!({"source_action_id":"reverse","source_row_id":"raw-open","kind":"split","per_share_money_atoms":null,"split_numerator":1,"split_denominator":2,"eligible_quantity_atoms":"3","per_share_money_scale":9})).unwrap();
        assert!(matches!(account.apply(ReducerEvent::CorporateAction {envelope:envelope("exact-reject",4),action:action.clone()}),Err(ReducerError::Precision("split_fraction_unresolved"))));
        action.simulation_resolution=Some(super::cash_event_sink::SimulatedSplitCashInLieuV1 {policy:"simulated_cash_in_lieu_at_effective_open".into(),price_atoms:20_000,price_scale:3,source_row_id:"raw-open".into()});
        let event=ReducerEvent::CorporateAction {envelope:envelope("split",4),action};account.apply(event.clone()).unwrap();
        let after=account.snapshot();assert_eq!(after.position.quantity,1);assert_eq!(after.cash-before.cash,10_000);assert_eq!(after.position.gross_basis,20_000);assert_eq!(after.position.entry_fee_pool,5);assert_eq!(after.position.realized,-2);
        match (after.valuation,before.valuation) { (ValuationSnapshot::Available{equity:a,..},ValuationSnapshot::Available{equity:b,..})=>assert_eq!(a,b),_=>panic!("split fixture valuation unavailable") };assert_eq!(account.apply(event).unwrap(),ApplyOutcome::DuplicateNoop);
    }

    #[test]
    fn off_grid_split_clears_only_the_stale_flat_mark() {
        use super::cash_event_sink::CorporateActionPayloadV1;

        for quantity in [0, 1] {
            let mut book = reducer();
            if quantity == 1 {
                book.apply(ReducerEvent::AcceptedOrder {
                    cash_budget_limit_atoms: None, order_metadata: None, envelope: envelope("buy", 1),
                    order_id: "buy".into(), side: Side::Buy, requested_quantity: 1,
                }).unwrap();
                book.apply(ReducerEvent::Fill {
                    envelope: envelope("fill", 2), order_id: "buy".into(),
                    fill_id: "fill".into(), quantity: 1, price: 10_000, fee: 0,
                }).unwrap();
            }
            book.apply(ReducerEvent::Mark { envelope: envelope("mark", 3), price: Some(10_000) }).unwrap();
            let before = book.snapshot();
            let action = CorporateActionPayloadV1 {
                simulation_resolution: None, corporate_action_knowledge: None, settlement_policy: None,
                source_action_id: "split-source".into(), source_row_id: "source-row".into(),
                kind: "split".into(), per_share_money_atoms: None, split_numerator: 3, split_denominator: 1,
                eligible_quantity_atoms: quantity.to_string(), per_share_money_scale: 2,
                parent_action_id: None, simulated_settlement: None, settlement_money_atoms: None,
            };
            let result = book.apply(ReducerEvent::CorporateAction { envelope: envelope("split", 4), action });
            if quantity == 0 {
                result.unwrap();
                assert_eq!(book.position.mark, None);
            } else {
                assert!(matches!(result, Err(super::ReducerError::Precision("split_mark_grid"))));
                assert_eq!(book.snapshot().position, before.position);
            }
            assert_eq!(book.snapshot().cash, before.cash);
            assert_eq!(book.snapshot().valuation, before.valuation);
        }
    }

    #[test]
    fn stock_actions_receivable_split_and_exactly_once() {
        let mut reducer = reducer();
        reducer.apply(ReducerEvent::AcceptedOrder { cash_budget_limit_atoms: None, order_metadata: None,  envelope:envelope("buy",1), order_id:"buy".into(), side:Side::Buy, requested_quantity:2 }).unwrap();
        reducer.apply(ReducerEvent::Fill { envelope:envelope("fill",2), order_id:"buy".into(), fill_id:"fill".into(), quantity:2, price:10000, fee:100 }).unwrap();
        reducer.apply(ReducerEvent::Mark { envelope:envelope("mark",3), price:Some(10000) }).unwrap();
        let action = super::cash_event_sink::CorporateActionPayloadV1 { simulation_resolution: None, corporate_action_knowledge:None,settlement_policy:None,source_action_id:"div-source".into(), source_row_id:"source-row".into(),
            kind:"dividend_receivable".into(), per_share_money_atoms:Some("49".into()), split_numerator:1, split_denominator:1,
            eligible_quantity_atoms:"2".into(), per_share_money_scale:2, parent_action_id:None, simulated_settlement:None, settlement_money_atoms:None };
        let dividend = ReducerEvent::CorporateAction { envelope:envelope("div",4), action };
        let before = reducer.snapshot();
        reducer.apply(dividend.clone()).unwrap();
        assert_eq!(reducer.apply(dividend).unwrap(), super::ApplyOutcome::DuplicateNoop);
        let after = reducer.snapshot();
        assert_eq!(after.cash, before.cash);
        assert_eq!(after.corporate_action_receivable_atoms, 98);
        let action = super::cash_event_sink::CorporateActionPayloadV1 { simulation_resolution: None, corporate_action_knowledge:None,settlement_policy:None,source_action_id:"split-source".into(), source_row_id:"source-row".into(),
            kind:"split".into(), per_share_money_atoms:None, split_numerator:2, split_denominator:1, eligible_quantity_atoms:"2".into(), per_share_money_scale:2, parent_action_id:None, simulated_settlement:None, settlement_money_atoms:None };
        reducer.apply(ReducerEvent::CorporateAction { envelope:envelope("split",5), action }).unwrap();
        assert_eq!(reducer.snapshot().position.quantity, 4);
        assert_eq!(reducer.snapshot().position.gross_basis, before.position.gross_basis);
        assert_eq!(reducer.snapshot().position.entry_fee_pool, before.position.entry_fee_pool);
        assert_eq!(reducer.valuation(), after.valuation);
        let before_settle = reducer.snapshot();
        let action:super::cash_event_sink::CorporateActionPayloadV1=serde_json::from_value(serde_json::json!({
            "source_action_id":"source-row::dividend_simulated_settlement","source_row_id":"source-row","kind":"dividend_simulated_settlement",
            "per_share_money_atoms":null,"split_numerator":1,"split_denominator":1,"eligible_quantity_atoms":"2","per_share_money_scale":2,
            "parent_action_id":"div-source","simulated_settlement":{"schema_version":"simulated_dividend_settlement.v1","delay_calendar_days":30,
                "due_calendar_date":"2024-02-01","effective_session_label":"2024-02-01","effective_time_ns":6,"settlement_source":"simulation_policy_not_provider_payment"}
        })).unwrap();
        let mut invalid=action.clone();invalid.simulated_settlement.as_mut().unwrap().settlement_source="provider_actual_payment".into();
        assert!(reducer.apply(ReducerEvent::CorporateAction {envelope:envelope("wrong-policy",6),action:invalid}).is_err());
        assert_eq!(reducer.snapshot().cash,before_settle.cash);
        assert_eq!(reducer.snapshot().corporate_action_receivable_atoms,98);
        let settlement=ReducerEvent::CorporateAction {envelope:envelope("settle",6),action};
        reducer.apply(settlement.clone()).unwrap();
        assert_eq!(reducer.snapshot().cash,before_settle.cash+98);
        assert_eq!(reducer.snapshot().corporate_action_receivable_atoms,0);
        match (reducer.valuation(),before_settle.valuation) {
            (super::ValuationSnapshot::Available{equity:a,..},super::ValuationSnapshot::Available{equity:b,..})=>assert_eq!(a,b),
            _=>panic!("settlement NAV unavailable"),
        }
        assert_eq!(reducer.apply(settlement.clone()).unwrap(),super::ApplyOutcome::DuplicateNoop);
        if let ReducerEvent::CorporateAction{mut action,..}=settlement {
            action.source_action_id="unknown-settlement".into();
            let mut raw=serde_json::to_value(action).unwrap();raw["parent_action_id"]=serde_json::json!("missing-parent");
            let action=serde_json::from_value(raw).unwrap();
            assert!(reducer.apply(ReducerEvent::CorporateAction {envelope:envelope("bad-settle",7),action}).is_err());
            assert_eq!(reducer.snapshot().cash,before_settle.cash+98);
        }

    }

    #[test]
    fn dividend_pipeline_receivable_split_and_exactly_once() {
        let base=reducer();
        let mut config=base.config.clone();config.initial_cash=30000;
        let mut reducer=CashQuantityReducer::new(config).unwrap();
        reducer.apply(ReducerEvent::AcceptedOrder { cash_budget_limit_atoms: None, order_metadata: None,  envelope:envelope("buy",1), order_id:"buy".into(), side:Side::Buy, requested_quantity:2 }).unwrap();
        reducer.apply(ReducerEvent::Fill { envelope:envelope("fill",2), order_id:"buy".into(), fill_id:"fill".into(), quantity:2, price:10000, fee:0 }).unwrap();
        reducer.apply(ReducerEvent::Mark { envelope:envelope("mark",3), price:Some(10000) }).unwrap();
        let action = super::cash_event_sink::CorporateActionPayloadV1 { simulation_resolution: None, corporate_action_knowledge:None,settlement_policy:None,source_action_id:"div-source".into(), source_row_id:"source-row".into(),
            kind:"dividend_receivable".into(), per_share_money_atoms:Some("50".into()), split_numerator:1, split_denominator:1,
            eligible_quantity_atoms:"2".into(), per_share_money_scale:2, parent_action_id:None, simulated_settlement:None, settlement_money_atoms:None };
        let dividend = ReducerEvent::CorporateAction { envelope:envelope("div",4), action };
        let before = reducer.snapshot();
        assert_eq!(before.cash,10000);assert_eq!(before.position.gross_basis,20000);
        reducer.apply(dividend.clone()).unwrap();
        assert_eq!(reducer.apply(dividend).unwrap(), super::ApplyOutcome::DuplicateNoop);
        let after = reducer.snapshot();
        assert_eq!(after.cash, before.cash);
        assert_eq!(after.corporate_action_receivable_atoms, 100);
        let action = super::cash_event_sink::CorporateActionPayloadV1 { simulation_resolution: None, corporate_action_knowledge:None,settlement_policy:None,source_action_id:"split-source".into(), source_row_id:"source-row".into(),
            kind:"split".into(), per_share_money_atoms:None, split_numerator:2, split_denominator:1, eligible_quantity_atoms:"2".into(), per_share_money_scale:2, parent_action_id:None, simulated_settlement:None, settlement_money_atoms:None };
        reducer.apply(ReducerEvent::CorporateAction { envelope:envelope("split",5), action }).unwrap();
        assert_eq!(reducer.snapshot().position.quantity, 4);
        assert_eq!(reducer.position.mark,Some(5000));
        assert_eq!(reducer.snapshot().corporate_action_receivable_atoms,100);
        assert_eq!(reducer.snapshot().position.gross_basis, before.position.gross_basis);
        assert_eq!(reducer.snapshot().position.entry_fee_pool, before.position.entry_fee_pool);
        assert_eq!(reducer.valuation(), after.valuation);
        let before_settle = reducer.snapshot();
        let action:super::cash_event_sink::CorporateActionPayloadV1=serde_json::from_value(serde_json::json!({
            "source_action_id":"source-row::dividend_simulated_settlement","source_row_id":"source-row","kind":"dividend_simulated_settlement",
            "per_share_money_atoms":null,"split_numerator":1,"split_denominator":1,"eligible_quantity_atoms":"2","per_share_money_scale":2,
            "parent_action_id":"div-source","simulated_settlement":{"schema_version":"simulated_dividend_settlement.v1","delay_calendar_days":30,
                "due_calendar_date":"2024-02-01","effective_session_label":"2024-02-01","effective_time_ns":6,"settlement_source":"simulation_policy_not_provider_payment"}
        })).unwrap();
        let mut invalid=action.clone();invalid.simulated_settlement.as_mut().unwrap().settlement_source="provider_actual_payment".into();
        assert!(reducer.apply(ReducerEvent::CorporateAction {envelope:envelope("wrong-policy",6),action:invalid}).is_err());
        assert_eq!(reducer.snapshot().cash,before_settle.cash);
        assert_eq!(reducer.snapshot().corporate_action_receivable_atoms,100);
        let settlement=ReducerEvent::CorporateAction {envelope:envelope("settle",6),action};
        reducer.apply(settlement.clone()).unwrap();
        assert_eq!(reducer.snapshot().cash,before_settle.cash+100);
        assert_eq!(reducer.snapshot().corporate_action_receivable_atoms,0);
        match (reducer.valuation(),before_settle.valuation) {
            (super::ValuationSnapshot::Available{equity:a,..},super::ValuationSnapshot::Available{equity:b,..})=>assert_eq!(a,b),
            _=>panic!("settlement NAV unavailable"),
        }
        assert_eq!(reducer.apply(settlement.clone()).unwrap(),super::ApplyOutcome::DuplicateNoop);
        if let ReducerEvent::CorporateAction{mut action,..}=settlement {
            action.source_action_id="unknown-settlement".into();
            let mut raw=serde_json::to_value(action).unwrap();raw["parent_action_id"]=serde_json::json!("missing-parent");
            let action=serde_json::from_value(raw).unwrap();
            assert!(reducer.apply(ReducerEvent::CorporateAction {envelope:envelope("bad-settle",7),action}).is_err());
            assert_eq!(reducer.snapshot().cash,before_settle.cash+100);
        }

    }

    fn envelope(event_id: &str, sequence: u64) -> EventEnvelope {
        EventEnvelope {
            event_id: event_id.into(),
            effective_time: i64::try_from(sequence).unwrap(),
            sequence,
            identity: ReducerIdentity {
                execution_id: "exec-1".into(),
                candidate_id: "candidate-1".into(),
                account_id: "account-1".into(),
                strategy_id: "strategy-1".into(),
                base_currency: "USD".into(),
                instrument: "SPY".into(),
            },
        }
    }

    type CashReplayPosting = (
        super::cash_event_sink::CashFinancialEventV1,
        Option<crate::unified_ledger::JournalEvent>,
    );

    fn cash_unmarked_replay(
        first_mark: i64,
        check: impl FnOnce(
            &super::cash_event_sink::CashEventSink,
            &rusqlite::Connection,
            &[CashReplayPosting],
        ),
    ) {
        use super::{ValuationSnapshot, cash_event_sink::{CashEventSink, RetentionMode}};
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("cash.sqlite");
        let mut producer = CashQuantityReducer::new_with_sink(
            reducer().config.clone(), CashEventSink::open(&path, RetentionMode::Full).unwrap(),
        ).unwrap();
        let mut replay = reducer();
        let events = [
            ReducerEvent::AcceptedOrder {
                envelope: envelope("buy", 1), order_id: "buy".into(), side: Side::Buy,
                requested_quantity: 1, cash_budget_limit_atoms: None, order_metadata: None,
            },
            ReducerEvent::Fill {
                envelope: envelope("fill", 2), order_id: "buy".into(), fill_id: "fill".into(),
                quantity: 1, price: 10_000, fee: 7,
            },
            ReducerEvent::Mark { envelope: envelope("mark", 3), price: Some(first_mark) },
            ReducerEvent::Mark { envelope: envelope("next-mark", 4), price: Some(10_200) },
        ];
        let mut entries = Vec::new();
        for (index, event) in events.into_iter().enumerate() {
            let financial = producer.to_financial_event(&event);
            producer.apply(event.clone()).unwrap();
            let (_, expected) = replay.apply_with_postings(event).unwrap();
            assert_eq!(producer.cash(), replay.cash());
            assert_eq!(producer.position(), replay.position());
            assert_eq!(producer.valuation(), replay.valuation());
            match producer.valuation() {
                ValuationSnapshot::Unavailable { cash, reason } => {
                    assert_eq!(index, 1);
                    assert_eq!(cash, 989_993);
                    assert_eq!(reason, "required_mark_unavailable");
                }
                ValuationSnapshot::Available { equity, .. } => {
                    assert_eq!(equity, match index {
                        0 => 1_000_000,
                        2 => 989_993 + first_mark,
                        3 => 1_000_193,
                        _ => panic!("unmarked fill must have unavailable NAV"),
                    });
                }
            }
            entries.push((financial, expected));
        }
        let sink = producer.sink.as_ref().unwrap().lock().unwrap();
        let reader = rusqlite::Connection::open(&path).unwrap();
        for (index, (financial, journal)) in entries.iter().enumerate() {
            sink.verify_postings(financial, journal.as_ref(), index > 0).unwrap();
        }
        sink.validate_posting_ownership().unwrap();
        check(&sink, &reader, &entries);
    }

    #[test]
    fn cash_unmarked_fill_and_first_mark_have_exact_postings() {
        use crate::unified_ledger::{Book, EventKind, Unit};
        for first in [10_100, 10_000] {
            cash_unmarked_replay(first, |_, reader, entries| {
                let totals = |index: usize, book: Book| {
                    entries[index].1.as_ref().unwrap().postings.iter()
                        .filter(|leg| leg.book == book).map(|leg| leg.atoms).sum::<i128>()
                };
                assert!(entries[0].1.is_none());
                assert_eq!(entries[1].1.as_ref().unwrap().kind, EventKind::Fill);
                assert_eq!(totals(1, Book::Cash), -10_007);
                assert_eq!(totals(1, Book::Position), 1);
                assert_eq!(totals(1, Book::CostBasis), 10_000);
                assert_eq!(totals(1, Book::ExecutionFee), 7);
                assert_eq!(totals(1, Book::MarkedAssets), 0);
                assert_eq!(entries[2].1.as_ref().unwrap().kind, EventKind::ValuationReady);
                assert_eq!(totals(2, Book::MarkedAssets), i128::from(first - 10_000));
                assert_eq!(totals(2, Book::CostBasis), 0);
                assert_eq!(totals(3, Book::MarkedAssets), i128::from(10_200 - first));
                for batch in entries.iter().filter_map(|(_, batch)| batch.as_ref()) {
                    for unit in [Unit::Money("USD".into()), Unit::Quantity("SPY".into())] {
                        assert_eq!(batch.postings.iter().filter(|leg| leg.unit == unit)
                            .map(|leg| leg.atoms).sum::<i128>(), 0);
                    }
                }
                let persisted: i64 = reader.query_row(
                    "SELECT count(*) FROM unified_posting_batches", [], |row| row.get(0),
                ).unwrap();
                assert_eq!(persisted, 3);
                println!("first={first}, opening_cash=1000000, cash=989993, basis=10000, fee=7, first_bridge={}, second_bridge={}, final_nav=1000193, persisted={persisted}",
                    first - 10_000, 10_200 - first);
            });
        }
    }

    #[test]
    fn cash_unmarked_replay_rejects_missing_fill_and_first_mark_even_when_builder_returns_none() {
        use super::cash_event_sink::SinkError;
        cash_unmarked_replay(10_100, |sink, db, entries| {
            for (index, (financial, journal)) in entries.iter().enumerate().take(3).skip(1) {
                let moved_key = format!("missing-test-{index}");
                assert_eq!(db.execute(
                    "UPDATE unified_posting_batches SET operation_key=?2 WHERE operation_key=?1",
                    [&financial.domain_key, &moved_key],
                ).unwrap(), 1);
                // Fill is mandatory from sealed kind; mark from observed readiness.
                for replayed in [journal.as_ref(), None] {
                    assert!(matches!(
                        sink.verify_postings(financial, replayed, index == 2),
                        Err(SinkError::Stage { code: "required_missing", .. })
                    ));
                }
            }
        });
    }

    #[test]
    fn cash_unmarked_replay_rejects_tampered_fill_and_marks() {
        use super::cash_event_sink::SinkError;
        cash_unmarked_replay(10_100, |sink, db, entries| {
            for (financial, expected) in &entries[1..] {
                assert_eq!(db.execute(
                    "UPDATE unified_posting_batches SET payload=x'00' WHERE operation_key=?1",
                    [&financial.domain_key],
                ).unwrap(), 1);
                assert!(matches!(
                    sink.verify_postings(financial, expected.as_ref(), true),
                    Err(SinkError::Stage { code: "replay_mismatch", .. })
                ));
            }
        });
    }

    #[test]
    fn cash_unmarked_replay_rejects_orphan_and_posting_attached_to_order() {
        use super::cash_event_sink::SinkError;
        cash_unmarked_replay(10_100, |sink, db, entries| {
            let orphan = "unbound-test-posting";
            let order = &entries[0].0;
            let fill = &entries[1].0;
            for key in [order.domain_key.as_str(), orphan] {
                db.execute(
                    "INSERT INTO unified_posting_batches SELECT ?1,payload FROM unified_posting_batches WHERE operation_key=?2",
                    [key, fill.domain_key.as_str()],
                ).unwrap();
            }
            assert!(matches!(
                sink.validate_posting_ownership(),
                Err(SinkError::Stage { code: "orphan", .. })
            ));
            assert!(matches!(
                sink.verify_postings(order, None, false),
                Err(SinkError::Stage { code: "replay_mismatch", .. })
            ));
        });
    }

    #[test]
    fn r1_terminal_cycle_retention_reconciles_sink_and_replay() {
        let temp=tempfile::tempdir().unwrap();
        let mut producer=CashQuantityReducer::new_with_sink(reducer().config.clone(),super::cash_event_sink::CashEventSink::open(temp.path().join("sink.sqlite3"),super::cash_event_sink::RetentionMode::Full).unwrap()).unwrap();
        let mut replay=reducer();
        let events=[
            ReducerEvent::AcceptedOrder{envelope:envelope("buy",1),order_id:"buy".into(),side:Side::Buy,requested_quantity:2,cash_budget_limit_atoms:None,order_metadata:None},
            ReducerEvent::Fill{envelope:envelope("buy-fill",2),order_id:"buy".into(),fill_id:"buy-fill".into(),quantity:2,price:10000,fee:0},
            ReducerEvent::AcceptedOrder{envelope:envelope("sell",3),order_id:"sell".into(),side:Side::Sell,requested_quantity:2,cash_budget_limit_atoms:None,order_metadata:None},
            ReducerEvent::Fill{envelope:envelope("sell-fill",4),order_id:"sell".into(),fill_id:"sell-fill".into(),quantity:2,price:11000,fee:0}
        ];
        for event in events {producer.apply(event.clone()).unwrap();replay.apply(event).unwrap();}
        let expected=producer.snapshot();let actual=replay.snapshot();
        assert_eq!(expected.position.closed_cycles,Vec::<u64>::new());assert_eq!(actual.position.closed_cycles,vec![1]);
        assert_eq!(actual.closed_cycle_count,1);assert_eq!(expected.closed_cycle_count,1);
        assert!(crate::result_validator::cash_terminals_match(&actual,&expected));
        let mut changed=expected.clone();changed.closed_cycle_count=0;assert!(!crate::result_validator::cash_terminals_match(&actual,&changed));
        changed=expected.clone();changed.cash+=1;assert!(!crate::result_validator::cash_terminals_match(&actual,&changed));
        let rows=producer.sink.as_ref().unwrap().lock().unwrap().stream_display_projection(0,10).unwrap();
        let closed=rows.iter().filter_map(|(_,_,p)|p.as_ref()).filter(|p|p["closed_cycle_id"].as_str()==Some("1")).count();assert_eq!(closed,1);
    }

    #[test]
    fn r1_partial_ioc_cancel_replay_preserves_split_pending_guard() {
        let mut producer=reducer(); let mut replay=reducer();
        let accepted=ReducerEvent::AcceptedOrder{envelope:envelope("submit",1),order_id:"order".into(),side:Side::Buy,requested_quantity:4,cash_budget_limit_atoms:None,order_metadata:None};
        let fill=ReducerEvent::Fill{envelope:envelope("fill",2),order_id:"order".into(),fill_id:"fill".into(),quantity:2,price:10000,fee:0};
        producer.apply(accepted.clone()).unwrap();replay.apply(accepted).unwrap();producer.apply(fill.clone()).unwrap();replay.apply(fill).unwrap();
        let action:super::cash_event_sink::CorporateActionPayloadV1=serde_json::from_value(serde_json::json!({"source_action_id":"split-source","source_row_id":"raw-open","kind":"split","per_share_money_atoms":null,"split_numerator":1,"split_denominator":2,"eligible_quantity_atoms":"2","per_share_money_scale":2})).unwrap();
        assert!(matches!(replay.apply(ReducerEvent::CorporateAction{envelope:envelope("premature-split",3),action:action.clone()}),Err(super::ReducerError::InvalidTransition("split_pending_order_unresolved"))));
        for event in [ReducerEvent::CancelRequested{envelope:envelope("cancel-request",3),order_id:"order".into()},ReducerEvent::CancelAcknowledged{envelope:envelope("cancel-ack",4),order_id:"order".into()}] {
            let before=serde_json::to_value(producer.to_financial_event(&event)).unwrap();
            producer.apply(event.clone()).unwrap();let canonical=producer.to_financial_event(&event);
            assert_eq!(before,serde_json::to_value(&canonical).unwrap());
            assert_eq!(canonical.order_id.as_deref(),Some("order"));assert_eq!(canonical.quantity_decimal,"2");
            let recovered=crate::result_validator::cash_cancel_replay_event(&canonical,event.envelope().clone(),&replay).unwrap();replay.apply(recovered).unwrap();
        }
        let split=ReducerEvent::CorporateAction{envelope:envelope("split",5),action};producer.apply(split.clone()).unwrap();replay.apply(split).unwrap();assert_eq!(producer.snapshot(),replay.snapshot());assert_eq!(replay.snapshot().position.quantity,1);
    }

    #[test]
    fn accepted_order_and_fill_canonical_events_preserve_the_same_order_id() {
        let mut reducer = reducer();
        let accepted = ReducerEvent::AcceptedOrder { cash_budget_limit_atoms: None, order_metadata: None,
            envelope: envelope("cash-entry::submit", 1),
            order_id: "order-1".into(),
            side: Side::Buy,
            requested_quantity: 13,
        };
        let accepted_payload = serde_json::to_value(reducer.to_financial_event(&accepted)).unwrap();
        assert_eq!(accepted_payload["event_kind"], "accepted_order");
        assert_eq!(accepted_payload["order_id"], "order-1");
        assert_eq!(accepted_payload["quantity_decimal"], "13");
        assert_eq!(accepted_payload["price_decimal"], "0");
        assert_eq!(accepted_payload["fee_decimal"], "0");

        reducer.apply(accepted).unwrap();
        let fill = ReducerEvent::Fill {
            envelope: envelope("cash-entry::fill", 2),
            fill_id: "fill-1".into(),
            order_id: "order-1".into(),
            quantity: 13,
            price: 76_131,
            fee: 0,
        };
        let fill_payload = serde_json::to_value(reducer.to_financial_event(&fill)).unwrap();
        assert_eq!(fill_payload["event_kind"], "fill");
        assert_eq!(fill_payload["order_id"], accepted_payload["order_id"]);
        assert_eq!(fill_payload["fill_id"], "fill-1");
        assert_eq!(fill_payload["price_decimal"], "76131");
    }

    #[test]
    fn events_without_order_identity_keep_the_legacy_canonical_shape() {
        let reducer = reducer();
        let mark = ReducerEvent::Mark {
            envelope: envelope("mark-1", 1),
            price: Some(76_169),
        };
        let payload = serde_json::to_value(reducer.to_financial_event(&mark)).unwrap();
        assert!(payload.get("order_id").is_none());
        let canonical = serde_jcs::to_string(&reducer.to_financial_event(&mark)).unwrap();
        assert_eq!(
            canonical,
            r#"{"domain_key":"exec-1:candidate-1:account-1:event:mark-1","effective_time_decimal":"1","event_id":"mark-1","event_kind":"mark","fee_decimal":"0","fill_id":null,"instrument":"SPY","price_decimal":"76169","quantity_decimal":"0","schema":"cash_financial_event.v1","scope_key":"exec-1:candidate-1:account-1","sequence_decimal":"1","side":""}"#
        );
    }

    #[test]
    fn overflowing_mark_marks_valuation_unavailable_without_aborting_apply() {
        let mut r = reducer();
        r.apply(ReducerEvent::AcceptedOrder {
            envelope: envelope("accept-1", 1),
            order_id: "order-1".into(),
            side: Side::Buy,
            requested_quantity: 10,
            cash_budget_limit_atoms: None,
            order_metadata: None,
        })
        .unwrap();
        r.apply(ReducerEvent::Fill {
            envelope: envelope("fill-1", 2),
            order_id: "order-1".into(),
            fill_id: "fill-1".into(),
            quantity: 10,
            price: 10_000,
            fee: 0,
        })
        .unwrap();
        r.apply(ReducerEvent::Mark {
            envelope: envelope("mark-overflow", 3),
            price: Some(i64::MAX),
        })
        .expect("overflowing mark must not abort reducer apply");
        let snapshot = r.snapshot();
        assert_eq!(snapshot.position.quantity, 10);
        assert_eq!(
            snapshot.valuation,
            super::ValuationSnapshot::Unavailable {
                cash: 900_000,
                reason: "mark_precision_or_overflow",
            }
        );
    }
}

impl ReducerEvent {
    fn envelope(&self) -> &EventEnvelope {
        match self {
            Self::AcceptedOrder { envelope, .. }
            | Self::Fill { envelope, .. }
            | Self::CancelRequested { envelope, .. }
            | Self::CancelAcknowledged { envelope, .. }
            | Self::Mark { envelope, .. }
            | Self::CashInterestAccrual { envelope, .. }
            | Self::StockBorrowFee { envelope, .. }
            | Self::CorporateAction { envelope, .. } => envelope,
        }
    }
}

fn validate_positive_increment(
    value: Atom,
    increment: Atom,
    what: &'static str,
) -> Result<(), ReducerError> {
    if value <= 0 {
        return Err(ReducerError::InvalidValue(what));
    }
    ScaleSpec::divisible(value, increment, what)
}
fn narrow(value: Wide) -> Result<Atom, ReducerError> {
    Atom::try_from(value).map_err(|_| ReducerError::Overflow)
}
fn add(left: Atom, right: Atom) -> Result<Atom, ReducerError> {
    narrow(
        (left as Wide)
            .checked_add(right as Wide)
            .ok_or(ReducerError::Overflow)?,
    )
}
fn sub(left: Atom, right: Atom) -> Result<Atom, ReducerError> {
    narrow(
        (left as Wide)
            .checked_sub(right as Wide)
            .ok_or(ReducerError::Overflow)?,
    )
}
fn power10(scale: u32) -> Result<Wide, ReducerError> {
    let mut value: Wide = 1;
    for _ in 0..scale {
        value = value.checked_mul(10).ok_or(ReducerError::Overflow)?;
    }
    Ok(value)
}

pub fn round_half_even(numerator: Wide, denominator: Wide) -> Result<Atom, ReducerError> {
    if denominator <= 0 {
        return Err(ReducerError::InvalidValue("round_denominator"));
    }
    let quotient = numerator / denominator;
    let remainder = numerator % denominator;
    let twice = remainder
        .checked_abs()
        .ok_or(ReducerError::Overflow)?
        .checked_mul(2)
        .ok_or(ReducerError::Overflow)?;
    let adjustment = if twice > denominator || (twice == denominator && quotient % 2 != 0) {
        if numerator >= 0 {
            1
        } else {
            -1
        }
    } else {
        0
    };
    narrow(
        quotient
            .checked_add(adjustment)
            .ok_or(ReducerError::Overflow)?,
    )
}

pub fn price_quantity_to_money(
    price: Atom,
    quantity: Atom,
    scales: &ScaleSpec,
) -> Result<Atom, ReducerError> {
    let product = (price as Wide)
        .checked_mul(quantity as Wide)
        .ok_or(ReducerError::Overflow)?;
    let source_scale = scales
        .price_scale
        .checked_add(scales.quantity_scale)
        .ok_or(ReducerError::Overflow)?;
    let (numerator, denominator) = if scales.money_scale >= source_scale {
        (
            product
                .checked_mul(power10(scales.money_scale - source_scale)?)
                .ok_or(ReducerError::Overflow)?,
            1,
        )
    } else {
        (product, power10(source_scale - scales.money_scale)?)
    };
    let result = round_half_even(numerator, denominator)?;
    if result <= 0 {
        return Err(ReducerError::ZeroConsideration);
    }
    ScaleSpec::divisible(result, scales.money_increment, "consideration_precision")?;
    Ok(result)
}

fn floor_mul_div(left: Atom, numerator: Atom, denominator: Atom) -> Result<Atom, ReducerError> {
    if denominator <= 0 || left < 0 || numerator < 0 {
        return Err(ReducerError::InvalidValue("floor_mul_div"));
    }
    let product = (left as Wide)
        .checked_mul(numerator as Wide)
        .ok_or(ReducerError::Overflow)?;
    narrow(product / denominator as Wide)
}

#[cfg(test)]
mod composition_split_resolution_tests {
    use super::*;
    #[test]
    fn original_whole_share_cash_in_lieu_preserves_basis_fee_and_realized() {
        let action:cash_event_sink::CorporateActionPayloadV1=serde_json::from_value(serde_json::json!({
            "kind":"split","source_action_id":"split","source_row_id":"raw",
            "per_share_money_atoms":null,"split_numerator":1,"split_denominator":2,
            "eligible_quantity_atoms":"15379000000",
            "simulation_resolution":{"policy":"simulated_cash_in_lieu_at_effective_open","price_atoms":160220,"price_scale":3,"source_row_id":"raw"}
        })).unwrap();
        let spec=ScaleSpec{money_scale:9,price_scale:3,quantity_scale:6,money_increment:1,price_increment:1,quantity_increment:1_000_000};
        let (qty,credit,basis,fee)=verified_split_resolution(15_379_000_000,1_030_090_270_000_000,1_030_090_270_000,&action,&spec,||Ok(false)).unwrap();
        assert_eq!((qty,credit,basis,fee),(7_689_000_000,80_110_000_000,66_980_315_365,66_980_315));
        assert_eq!(credit-basis-fee,13_062_704_320);
    }

    #[test]
    fn reverse_split_cash_in_lieu_closing_to_zero_records_closed_cycle_id_and_projection() {
        let identity = ReducerIdentity {
            execution_id: "exec-split".into(),
            candidate_id: "cand-split".into(),
            account_id: "acct-split".into(),
            strategy_id: "strat-split".into(),
            base_currency: "USD".into(),
            instrument: "AAA".into(),
        };
        let config = ReducerConfig {
            scales: ScaleSpec {
                money_scale: 2,
                price_scale: 2,
                quantity_scale: 0,
                money_increment: 1,
                price_increment: 1,
                quantity_increment: 1,
            },
            initial_cash: 10_000,
            identity: identity.clone(),
        };
        let env = |id: &str, t: i64, seq: u64| EventEnvelope {
            event_id: id.into(),
            effective_time: t,
            sequence: seq,
            identity: identity.clone(),
        };
        let split_action: cash_event_sink::CorporateActionPayloadV1 =
            serde_json::from_value(serde_json::json!({
                "kind": "split",
                "source_action_id": "row-2::split",
                "source_row_id": "row-2",
                "per_share_money_atoms": null,
                "split_numerator": 1,
                "split_denominator": 2,
                "eligible_quantity_atoms": "1",
                "simulation_resolution": {
                    "policy": "simulated_cash_in_lieu_at_effective_open",
                    "price_atoms": 60_00,
                    "price_scale": 2,
                    "source_row_id": "row-2"
                }
            }))
            .unwrap();

        // 1. In-memory mode: closed_cycles vector records cycle 1.
        let mut mem_reducer = CashQuantityReducer::new(config.clone()).unwrap();
        mem_reducer
            .apply(ReducerEvent::AcceptedOrder {
                envelope: env("o1", 10, 1),
                order_id: "ord-1".into(),
                side: Side::Buy,
                requested_quantity: 1,
                cash_budget_limit_atoms: None,
                order_metadata: None,
            })
            .unwrap();
        mem_reducer
            .apply(ReducerEvent::Fill {
                envelope: env("f1", 20, 2),
                fill_id: "fill-1".into(),
                order_id: "ord-1".into(),
                quantity: 1,
                price: 50_00,
                fee: 0,
            })
            .unwrap();
        assert_eq!(mem_reducer.position().cycle_id, Some(1));
        mem_reducer
            .apply(ReducerEvent::CorporateAction {
                envelope: env("ca1", 30, 3),
                action: split_action.clone(),
            })
            .unwrap();
        assert_eq!(mem_reducer.position().quantity, 0);
        assert_eq!(mem_reducer.position().cycle_id, None);
        assert_eq!(mem_reducer.position().closed_cycles, vec![1]);
        assert_eq!(mem_reducer.snapshot().closed_cycle_count, 1);
        assert_eq!(mem_reducer.cash(), 80_00);

        // 2. Sink mode: display_projection emits matching closed_cycle_id = "1" and completed = true.
        let dir = tempfile::tempdir().unwrap();
        let sink_path = dir.path().join("split_close.sqlite3");
        let sink = CashEventSink::open(&sink_path, cash_event_sink::RetentionMode::Full).unwrap();
        let mut sink_reducer = CashQuantityReducer::new_with_sink(config, sink).unwrap();
        sink_reducer
            .apply(ReducerEvent::AcceptedOrder {
                envelope: env("o1", 10, 1),
                order_id: "ord-1".into(),
                side: Side::Buy,
                requested_quantity: 1,
                cash_budget_limit_atoms: None,
                order_metadata: None,
            })
            .unwrap();
        sink_reducer
            .apply(ReducerEvent::Fill {
                envelope: env("f1", 20, 2),
                fill_id: "fill-1".into(),
                order_id: "ord-1".into(),
                quantity: 1,
                price: 50_00,
                fee: 0,
            })
            .unwrap();
        sink_reducer
            .apply(ReducerEvent::CorporateAction {
                envelope: env("ca1", 30, 3),
                action: split_action,
            })
            .unwrap();
        drop(sink_reducer);
        let reader = CashEventSink::open(&sink_path, cash_event_sink::RetentionMode::Full).unwrap();
        let projections = reader.stream_display_projection(0, 10).unwrap();
        let split_proj = projections
            .iter()
            .find(|(_, id, _)| id == "ca1")
            .and_then(|(_, _, proj)| proj.as_ref())
            .expect("split event display projection must exist");
        assert_eq!(split_proj["completed"], serde_json::json!(true));
        assert_eq!(split_proj["closed_cycle_id"], serde_json::json!("1"));
    }
}
