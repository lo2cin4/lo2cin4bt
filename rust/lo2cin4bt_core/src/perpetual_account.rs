//! Strategy-independent, single-instrument USDT linear perpetual accounting.
//! Consumes fills produced by the shared order lifecycle; it is not a matcher.
//! Explicit fixed margin assumptions, no order reservation or liquidation fills.
use crate::cash_quantity::{
    price_quantity_to_money, round_half_even, Atom, EventEnvelope, ReducerError, ReducerIdentity,
    ScaleSpec, Side,
};
use crate::perpetual_account_data::{decimal_to_atoms, FundingEvent, MarkBar};
use std::collections::HashMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub enum SameTimestampPolicy {
    FundingBeforeFill,
    FillBeforeFunding,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub identity: ReducerIdentity,
    pub scales: ScaleSpec,
    pub initial_wallet: Atom,
    pub initial_margin_bps: u32,
    pub maintenance_margin_bps: u32,
    /// Required provenance/assumption identity; fixed ratios are not historical tiers.
    pub terms_policy: String,
    pub max_mark_age_ns: i64,
    pub same_timestamp: SameTimestampPolicy,
    pub max_events: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Numeric(ReducerError),
    Invalid(&'static str),
    Identity,
    Causality,
    Conflict,
    MissingMark,
    StaleMark,
    InsufficientMargin,
    EventLimit,
}
impl From<ReducerError> for Error {
    fn from(value: ReducerError) -> Self {
        Self::Numeric(value)
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub envelope: EventEnvelope,
    pub kind: EventKind,
}

impl Event {
    /// The caller must obtain rows from the validated sealed account artifact.
    /// These adapters are account-only; they never publish strategy features.
    pub fn from_funding(
        envelope: EventEnvelope,
        row: &FundingEvent,
        scales: &ScaleSpec,
    ) -> Result<Self, Error> {
        scales.validate()?;
        if row.symbol != envelope.identity.instrument
            || row.funding_time_ms.checked_mul(1_000_000) != Some(envelope.effective_time)
            || row
                .rate_type
                .as_deref()
                .is_some_and(|value| value != "Regular")
        {
            return Err(Error::Invalid("funding_source_identity_or_time"));
        }
        let rate_numerator = decimal_to_atoms(&row.rate, 18, false)
            .map_err(|_| Error::Invalid("funding_rate_precision"))?;
        let mark_price = decimal_to_atoms(&row.settlement_mark, scales.price_scale, true)
            .map_err(|_| Error::Invalid("funding_mark_precision"))?;
        Ok(Self {
            envelope,
            kind: EventKind::Funding {
                settlement_id: format!(
                    "binance:usdt_perpetual:{}:{}",
                    row.symbol, row.funding_time_ms
                ),
                rate_numerator,
                rate_scale: 18,
                mark_price,
            },
        })
    }

    pub fn from_mark_bar(
        envelope: EventEnvelope,
        row: &MarkBar,
        scales: &ScaleSpec,
    ) -> Result<Self, Error> {
        scales.validate()?;
        if row.symbol != envelope.identity.instrument
            || row.open_time_ms < 0
            || row.open_time_ms > row.close_time_ms
            || row.close_time_ms.checked_add(1) != Some(row.available_at_proxy_ms)
            || row.available_at_proxy_ms.checked_mul(1_000_000) != Some(envelope.effective_time)
        {
            return Err(Error::Invalid("mark_source_identity_or_time"));
        }
        let price = decimal_to_atoms(&row.close, scales.price_scale, true)
            .map_err(|_| Error::Invalid("mark_precision"))?;
        Ok(Self {
            envelope,
            kind: EventKind::Mark { price },
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EventKind {
    Order(OrderEvent),
    Mark {
        price: Atom,
    },
    Fill {
        order_id: String,
        fill_id: String,
        side: Side,
        quantity: Atom,
        price: Atom,
        /// Positive is a charge, negative is an explicitly supplied rebate.
        fee: Atom,
    },
    Funding {
        settlement_id: String,
        rate_numerator: i64,
        rate_scale: u32,
        mark_price: Atom,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OrderEvent {
    Accepted {
        order_id: String,
        side: Side,
        quantity: Atom,
    },
    CancelRequested {
        order_id: String,
    },
    CancelAcknowledged {
        order_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub wallet: Atom,
    pub quantity: Atom,
    pub entry_basis: Atom,
    pub realized_pnl: Atom,
    pub fees: Atom,
    pub funding_net: Atom,
    pub mark: Option<Atom>,
    pub unrealized_pnl: Atom,
    pub equity: Atom,
    pub initial_margin: Atom,
    pub maintenance_margin: Atom,
    /// Position-only availability; outstanding orders must be reserved by the lifecycle adapter.
    pub available_after_position_margin: Atom,
    pub liquidation_required: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub event_id: String,
    pub wallet_delta: Atom,
    pub closed_quantity: Atom,
    pub opened_quantity: Atom,
    pub realized_delta: Atom,
    pub fee: Atom,
    pub funding_delta: Atom,
    pub after: Snapshot,
}

#[derive(Clone, Debug)]
struct State {
    wallet: Atom,
    quantity: Atom,
    basis: Atom,
    realized: Atom,
    fees: Atom,
    funding: Atom,
    clearing_delta: i128,
    mark: Option<(Atom, i64)>,
    last: Option<(i64, u8, u64)>,
}

pub(crate) struct PerpetualAccountCheckpoint(State);

pub struct PerpetualAccount {
    config: Config,
    state: State,
    // Bounded component replay identities. Durable ledger/sink integration is a later adapter.
    events: HashMap<String, Event>,
    economic_ids: HashMap<String, String>,
}

fn overflow() -> Error {
    Error::Numeric(ReducerError::Overflow)
}
fn narrow(n: i128) -> Result<Atom, Error> {
    i64::try_from(n).map_err(|_| overflow())
}
fn add(a: Atom, b: Atom) -> Result<Atom, Error> {
    a.checked_add(b).ok_or_else(overflow)
}
fn sub(a: Atom, b: Atom) -> Result<Atom, Error> {
    a.checked_sub(b).ok_or_else(overflow)
}
fn magnitude(n: Atom) -> Result<Atom, Error> {
    n.checked_abs().ok_or_else(overflow)
}
fn product(a: i128, b: i128) -> Result<i128, Error> {
    a.checked_mul(b).ok_or_else(overflow)
}
fn power(scale: u32) -> Result<i128, Error> {
    10_i128.checked_pow(scale).ok_or_else(overflow)
}
fn valid_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}
fn aligned(value: Atom, increment: Atom) -> Result<(), Error> {
    if value % increment != 0 {
        return Err(Error::Invalid("increment"));
    }
    Ok(())
}

impl PerpetualAccount {
    pub fn new(config: Config) -> Result<Self, Error> {
        config.scales.validate()?;
        if config.identity.base_currency != "USDT"
            || [
                &config.identity.execution_id,
                &config.identity.candidate_id,
                &config.identity.account_id,
                &config.identity.strategy_id,
                &config.identity.instrument,
            ]
            .iter()
            .any(|v| !valid_id(v))
        {
            return Err(Error::Identity);
        }
        if config.initial_wallet <= 0
            || config.initial_margin_bps == 0
            || config.initial_margin_bps > 10000
            || config.maintenance_margin_bps == 0
            || config.maintenance_margin_bps >= config.initial_margin_bps
            || !valid_id(&config.terms_policy)
            || config.max_mark_age_ns < 0
            || config.max_events == 0
            || config.max_events > 100000
        {
            return Err(Error::Invalid("account_terms"));
        }
        aligned(config.initial_wallet, config.scales.money_increment)?;
        let wallet = config.initial_wallet;
        Ok(Self {
            config,
            state: State {
                wallet,
                quantity: 0,
                basis: 0,
                realized: 0,
                fees: 0,
                funding: 0,
                clearing_delta: 0,
                mark: None,
                last: None,
            },
            events: HashMap::new(),
            economic_ids: HashMap::new(),
        })
    }

    pub(crate) fn checkpoint_for_operation(&self) -> PerpetualAccountCheckpoint {
        PerpetualAccountCheckpoint(self.state.clone())
    }

    pub(crate) fn restore_operation(&mut self, checkpoint: PerpetualAccountCheckpoint) {
        let last_sequence = checkpoint.0.last.map_or(0, |(_, _, sequence)| sequence);
        self.events.retain(|_, event| event.envelope.sequence <= last_sequence);
        self.economic_ids.retain(|_, id| self.events.contains_key(id));
        self.state = checkpoint.0;
    }

    /// Clearing can move cash but cannot change positions, mark or P&L.
    pub(crate) fn apply_clearing_delta(&mut self, delta: Atom) -> Result<(), Error> {
        aligned(delta, self.config.scales.money_increment)?;
        let mut next = self.state.clone();
        next.wallet = add(next.wallet, delta)?;
        next.clearing_delta = next.clearing_delta.checked_add(i128::from(delta)).ok_or_else(overflow)?;
        let after = self.value(&next)?;
        if delta < 0 && (next.wallet < 0 || after.available_after_position_margin < 0) {
            return Err(Error::InsufficientMargin);
        }
        self.state = next;
        Ok(())
    }

    pub fn snapshot(&self) -> Result<Snapshot, Error> {
        self.value(&self.state)
    }

    pub(crate) fn last_key(&self) -> Option<(i64, u64)> {
        self.state.last.map(|(time, _, seq)| (time, seq))
    }

    pub(crate) fn configuration(&self) -> &Config {
        &self.config
    }

    pub(crate) fn last_ordering(&self) -> Option<(i64, u8, u64)> {
        self.state.last
    }

    pub(crate) fn identity(&self) -> &ReducerIdentity {
        &self.config.identity
    }
    pub(crate) fn event_limit(&self) -> usize {
        self.config.max_events
    }

    /// A small speculative state, never a copy of the retained event history.
    pub(crate) fn planning_copy(&self) -> Self {
        let mut config = self.config.clone();
        config.max_events = config.max_events.saturating_sub(self.events.len());
        Self {
            config,
            state: self.state.clone(),
            events: HashMap::new(),
            economic_ids: HashMap::new(),
        }
    }

    pub(crate) fn prevalidate_events(&self, events: &[Event]) -> Result<(), Error> {
        let mut trial = self.planning_copy();
        for event in events {
            if let Some(previous) = self.events.get(&event.envelope.event_id) {
                if previous != event {
                    return Err(Error::Conflict);
                }
                continue;
            }
            let economic_id = match &event.kind {
                EventKind::Fill { fill_id, .. } => Some(format!("fill:{fill_id}")),
                EventKind::Funding { settlement_id, .. } => {
                    Some(format!("funding:{settlement_id}"))
                }
                _ => None,
            };
            if economic_id
                .as_ref()
                .is_some_and(|id| self.economic_ids.contains_key(id))
            {
                return Err(Error::Conflict);
            }
            trial.apply(event.clone())?;
        }
        Ok(())
    }

    /// Conservative gross-order reservation. Does not spend hoped-for closing
    /// proceeds or immediate favourable mark P&L. Reduce-only orders are handled
    /// by the shared lifecycle's position cap and reserve their fee only.
    pub(crate) fn order_reserve(
        &self,
        side: Side,
        quantity: Atom,
        price: Atom,
        fee: Atom,
        time: i64,
    ) -> Result<Atom, Error> {
        if quantity <= 0 || price <= 0 || fee < 0 {
            return Err(Error::Invalid("order_amount"));
        }
        aligned(quantity, self.config.scales.quantity_increment)?;
        aligned(price, self.config.scales.price_increment)?;
        aligned(fee, self.config.scales.money_increment)?;
        let (mark, mark_time) = self.state.mark.ok_or(Error::MissingMark)?;
        if time < mark_time {
            return Err(Error::Causality);
        }
        if time - mark_time > self.config.max_mark_age_ns {
            return Err(Error::StaleMark);
        }
        let scale = self.config.scales.price_scale + self.config.scales.quantity_scale;
        let margin = self.money(
            product(
                product(price.max(mark) as i128, quantity as i128)?,
                self.config.initial_margin_bps as i128,
            )?,
            scale + 4,
            true,
        )?;
        let adverse = if side == Side::Buy {
            sub(price, mark)?.max(0)
        } else {
            sub(mark, price)?.max(0)
        };
        let loss = self.money(product(adverse as i128, quantity as i128)?, scale, true)?;
        add(add(margin, fee)?, loss)
    }

    pub fn replay(config: Config, events: &[Event]) -> Result<Self, Error> {
        let mut result = Self::new(config)?;
        for event in events {
            result.apply(event.clone())?;
        }
        Ok(result)
    }

    /// Exact repeated event is a no-op, conflicting identity is an error.
    /// Every failed transition leaves both money and replay identities unchanged.
    pub fn apply(&mut self, event: Event) -> Result<Option<Receipt>, Error> {
        let envelope = &event.envelope;
        if envelope.identity != self.config.identity {
            return Err(Error::Identity);
        }
        if !valid_id(&envelope.event_id) || envelope.effective_time < 0 || envelope.sequence == 0 {
            return Err(Error::Invalid("event_envelope"));
        }
        if let Some(previous) = self.events.get(&envelope.event_id) {
            return if previous == &event {
                Ok(None)
            } else {
                Err(Error::Conflict)
            };
        }
        if self.events.len() >= self.config.max_events {
            return Err(Error::EventLimit);
        }
        let rank = match (&event.kind, self.config.same_timestamp) {
            (EventKind::Order(_), _) => self
                .state
                .last
                .filter(|(time, _, _)| *time == envelope.effective_time)
                .map_or(0, |(_, rank, _)| rank),
            (EventKind::Mark { .. }, _) => 0,
            (EventKind::Funding { .. }, SameTimestampPolicy::FundingBeforeFill)
            | (EventKind::Fill { .. }, SameTimestampPolicy::FillBeforeFunding) => 1,
            _ => 2,
        };
        if let Some((time, previous_rank, sequence)) = self.state.last {
            if envelope.sequence <= sequence
                || envelope.effective_time < time
                || (envelope.effective_time == time && rank < previous_rank)
            {
                return Err(Error::Causality);
            }
        }
        let economic_id = match &event.kind {
            EventKind::Fill {
                fill_id, order_id, ..
            } => {
                if !valid_id(fill_id) || !valid_id(order_id) {
                    return Err(Error::Invalid("fill_identity"));
                }
                Some(format!("fill:{fill_id}"))
            }
            EventKind::Funding { settlement_id, .. } => {
                if !valid_id(settlement_id) {
                    return Err(Error::Invalid("funding_identity"));
                }
                Some(format!("funding:{settlement_id}"))
            }
            _ => None,
        };
        if economic_id
            .as_ref()
            .is_some_and(|id| self.economic_ids.contains_key(id))
        {
            return Err(Error::Conflict);
        }
        let before = self.value(&self.state)?;
        let mut next = self.state.clone();
        let mut closed = 0;
        let mut opened = 0;
        let mut realized = 0;
        let mut fee_delta = 0;
        let mut funding_delta = 0;
        match &event.kind {
            EventKind::Order(order) => {
                let order_id = match order {
                    OrderEvent::Accepted {
                        order_id, quantity, ..
                    } => {
                        if *quantity <= 0 {
                            return Err(Error::Invalid("order_quantity"));
                        }
                        aligned(*quantity, self.config.scales.quantity_increment)?;
                        order_id
                    }
                    OrderEvent::CancelRequested { order_id }
                    | OrderEvent::CancelAcknowledged { order_id } => order_id,
                };
                if !valid_id(order_id) {
                    return Err(Error::Invalid("order_identity"));
                }
            }
            EventKind::Mark { price } => {
                if *price <= 0 {
                    return Err(Error::Invalid("mark_price"));
                }
                next.mark = Some((*price, envelope.effective_time));
            }
            EventKind::Funding {
                rate_numerator,
                rate_scale,
                mark_price,
                ..
            } => {
                if *mark_price <= 0 || *rate_scale > 18 {
                    return Err(Error::Invalid("funding_rate_or_mark"));
                }
                let product = product(
                    product(next.quantity as i128, *mark_price as i128)?,
                    *rate_numerator as i128,
                )?;
                funding_delta = self.money(
                    product.checked_neg().ok_or_else(overflow)?,
                    self.config.scales.price_scale + self.config.scales.quantity_scale + rate_scale,
                    false,
                )?;
                next.wallet = add(next.wallet, funding_delta)?;
                next.funding = add(next.funding, funding_delta)?;
                next.mark = Some((*mark_price, envelope.effective_time));
            }
            EventKind::Fill {
                side,
                quantity,
                price,
                fee,
                ..
            } => {
                if *quantity <= 0 || *price <= 0 {
                    return Err(Error::Invalid("fill_price_or_quantity"));
                }
                aligned(*quantity, self.config.scales.quantity_increment)?;
                aligned(*price, self.config.scales.price_increment)?;
                aligned(*fee, self.config.scales.money_increment)?;
                let (_, mark_time) = next.mark.ok_or(Error::MissingMark)?;
                if envelope
                    .effective_time
                    .checked_sub(mark_time)
                    .ok_or_else(overflow)?
                    > self.config.max_mark_age_ns
                {
                    return Err(Error::StaleMark);
                }
                let delta = if *side == Side::Buy {
                    *quantity
                } else {
                    quantity.checked_neg().ok_or_else(overflow)?
                };
                let old_abs = magnitude(next.quantity)?;
                let new_quantity = add(next.quantity, delta)?;
                magnitude(new_quantity)?;
                if next.quantity != 0 && next.quantity.signum() != delta.signum() {
                    closed = old_abs.min(*quantity);
                }
                opened = sub(*quantity, closed)?;
                if closed > 0 {
                    let basis = if closed == old_abs {
                        next.basis
                    } else {
                        let units = round_half_even(
                            product(next.basis as i128, closed as i128)?,
                            product(old_abs as i128, self.config.scales.money_increment as i128)?,
                        )?;
                        narrow(product(
                            units as i128,
                            self.config.scales.money_increment as i128,
                        )?)?
                    };
                    let close_notional =
                        price_quantity_to_money(*price, closed, &self.config.scales)?;
                    realized = narrow(product(
                        sub(close_notional, basis)? as i128,
                        next.quantity.signum() as i128,
                    )?)?;
                    next.basis = sub(next.basis, basis)?;
                }
                if opened > 0 {
                    if before.liquidation_required {
                        return Err(Error::InsufficientMargin);
                    }
                    next.basis = add(
                        next.basis,
                        price_quantity_to_money(*price, opened, &self.config.scales)?,
                    )?;
                }
                next.quantity = new_quantity;
                fee_delta = *fee;
                next.wallet = sub(add(next.wallet, realized)?, fee_delta)?;
                next.realized = add(next.realized, realized)?;
                next.fees = add(next.fees, fee_delta)?;
            }
        }
        let after = self.value(&next)?;
        if opened > 0 && (after.available_after_position_margin < 0 || after.liquidation_required) {
            return Err(Error::InsufficientMargin);
        }
        // Reconcile using a wide intermediate; failed arithmetic never partially commits.
        let income_wallet = self.config.initial_wallet as i128 + next.realized as i128
            - next.fees as i128 + next.funding as i128;
        let wallet = narrow(income_wallet.checked_add(next.clearing_delta).ok_or_else(overflow)?)?;
        if wallet != next.wallet
            || (next.quantity == 0 && next.basis != 0)
            || (next.quantity != 0 && next.basis <= 0)
        {
            return Err(Error::Invalid("account_conservation"));
        }
        let receipt = Receipt {
            event_id: envelope.event_id.clone(),
            wallet_delta: sub(after.wallet, before.wallet)?,
            closed_quantity: closed,
            opened_quantity: opened,
            realized_delta: realized,
            fee: fee_delta,
            funding_delta,
            after,
        };
        next.last = Some((envelope.effective_time, rank, envelope.sequence));
        if let Some(id) = economic_id {
            self.economic_ids.insert(id, envelope.event_id.clone());
        }
        self.events.insert(envelope.event_id.clone(), event);
        self.state = next;
        Ok(Some(receipt))
    }

    fn money(&self, numerator: i128, source_scale: u32, ceil: bool) -> Result<Atom, Error> {
        let scale = self.config.scales.money_scale;
        let (n, d) = if scale >= source_scale {
            (product(numerator, power(scale - source_scale)?)?, 1)
        } else {
            (numerator, power(source_scale - scale)?)
        };
        let d = product(d, self.config.scales.money_increment as i128)?;
        let units = if ceil {
            if n < 0 {
                return Err(Error::Invalid("negative_margin"));
            }
            narrow(n / d + if n % d == 0 { 0 } else { 1 })?
        } else {
            round_half_even(n, d)?
        };
        narrow(product(
            units as i128,
            self.config.scales.money_increment as i128,
        )?)
    }

    fn value(&self, state: &State) -> Result<Snapshot, Error> {
        let mut unrealized = 0;
        let mut initial = 0;
        let mut maintenance = 0;
        if state.quantity != 0 {
            let mark = state.mark.ok_or(Error::MissingMark)?.0;
            let notional = product(mark as i128, magnitude(state.quantity)? as i128)?;
            let scale = self.config.scales.price_scale + self.config.scales.quantity_scale;
            unrealized = narrow(product(
                sub(self.money(notional, scale, false)?, state.basis)? as i128,
                state.quantity.signum() as i128,
            )?)?;
            initial = self.money(
                product(notional, self.config.initial_margin_bps as i128)?,
                scale + 4,
                true,
            )?;
            maintenance = self.money(
                product(notional, self.config.maintenance_margin_bps as i128)?,
                scale + 4,
                true,
            )?;
        }
        let equity = add(state.wallet, unrealized)?;
        Ok(Snapshot {
            wallet: state.wallet,
            quantity: state.quantity,
            entry_basis: state.basis,
            realized_pnl: state.realized,
            fees: state.fees,
            funding_net: state.funding,
            mark: state.mark.map(|x| x.0),
            unrealized_pnl: unrealized,
            equity,
            initial_margin: initial,
            maintenance_margin: maintenance,
            available_after_position_margin: sub(equity, initial)?,
            liquidation_required: state.quantity != 0 && equity <= maintenance,
        })
    }
}
