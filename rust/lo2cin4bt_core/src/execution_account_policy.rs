//! Account policy behind the shared IOC order lifecycle, not another matcher.
use super::*;
use crate::perpetual_account::{self as perp, PerpetualAccount};

#[expect(clippy::large_enum_variant, reason = "Keep owned reducer state inline on the per-event execution path")]
pub(super) enum AccountPolicy {
    Cash(CashQuantityReducer),
    Perpetual(PerpetualAccount),
}

fn perp_error(error: perp::Error) -> MatcherError {
    MatcherError::Perpetual(error)
}

fn perpetual_event(event: ReducerEvent, side: Option<Side>) -> Result<perp::Event, MatcherError> {
    let (envelope, kind) = match event {
        ReducerEvent::CashInterestAccrual { .. } | ReducerEvent::CorporateAction { .. } | ReducerEvent::StockBorrowFee { .. } => return Err(MatcherError::AccountModelMismatch),
        ReducerEvent::AcceptedOrder {
            envelope,
            order_id,
            side,
            requested_quantity,
            ..
        } => (
            envelope,
            perp::EventKind::Order(perp::OrderEvent::Accepted {
                order_id,
                side,
                quantity: requested_quantity,
            }),
        ),
        ReducerEvent::CancelRequested { envelope, order_id } => (
            envelope,
            perp::EventKind::Order(perp::OrderEvent::CancelRequested { order_id }),
        ),
        ReducerEvent::CancelAcknowledged { envelope, order_id } => (
            envelope,
            perp::EventKind::Order(perp::OrderEvent::CancelAcknowledged { order_id }),
        ),
        ReducerEvent::Mark { envelope, price } => (
            envelope,
            perp::EventKind::Mark {
                price: price.ok_or(MatcherError::ValuationUnavailable)?,
            },
        ),
        ReducerEvent::Fill {
            envelope,
            fill_id,
            order_id,
            quantity,
            price,
            fee,
        } => (
            envelope,
            perp::EventKind::Fill {
                fill_id,
                order_id,
                side: side.ok_or(MatcherError::UnknownOrder)?,
                quantity,
                price,
                fee,
            },
        ),
    };
    Ok(perp::Event { envelope, kind })
}

type AccountSizingView = (Atom, Atom, Atom, Option<(i64, u64)>);

impl AccountPolicy {
    pub(super) fn apply(
        &mut self,
        event: ReducerEvent,
        side: Option<Side>,
    ) -> Result<Option<perp::Receipt>, MatcherError> {
        match self {
            Self::Cash(account) => {
                account.apply(event).map_err(MatcherError::Reducer)?;
                Ok(None)
            }
            Self::Perpetual(account) => account
                .apply(perpetual_event(event, side)?)
                .map_err(perp_error),
        }
    }
    pub(super) fn prevalidate_events(
        &self,
        events: &[ReducerEvent],
        orders: &HashMap<String, OrderState>,
    ) -> Result<(), MatcherError> {
        match self {
            Self::Cash(account) => account
                .prevalidate_events(events)
                .map_err(MatcherError::Reducer),
            Self::Perpetual(account) => {
                let converted = events
                    .iter()
                    .map(|event| {
                        let side = match event {
                            ReducerEvent::Fill { order_id, .. } => {
                                orders.get(order_id).map(|order| order.side)
                            }
                            _ => None,
                        };
                        perpetual_event(event.clone(), side)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                account.prevalidate_events(&converted).map_err(perp_error)
            }
        }
    }
    pub(super) fn cash_snapshot(&self) -> Result<ReducerSnapshot, MatcherError> {
        match self {
            Self::Cash(a) => a.checked_snapshot().map_err(MatcherError::Reducer),
            _ => Err(MatcherError::AccountModelMismatch),
        }
    }
    pub(super) fn sizing_view(
        &self,
    ) -> Result<AccountSizingView, MatcherError> {
        match self {
            Self::Cash(a) => {
                let s = a.snapshot();
                match a.valuation() {
                    ValuationSnapshot::Available {
                        equity,
                        market_value,
                        ..
                    } => Ok((
                        equity,
                        market_value,
                        a.position().quantity,
                        s.last_effective_time.zip(s.last_sequence),
                    )),
                    _ => Err(MatcherError::ValuationUnavailable),
                }
            }
            Self::Perpetual(a) => {
                let s = a.snapshot().map_err(perp_error)?;
                // Signed current exposure is independent of wallet principal.
                s.mark.ok_or(MatcherError::ValuationUnavailable)?;
                // Use the account's already-rounded mark valuation. Signed
                // basis + unrealized P&L equals signed current notional for
                // both sides; do not recalculate it with cash rounding rules.
                let signed = s
                    .entry_basis
                    .checked_mul(s.quantity.signum())
                    .and_then(|basis| basis.checked_add(s.unrealized_pnl))
                    .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                Ok((s.equity, signed, s.quantity, a.last_key()))
            }
        }
    }
    pub(super) fn sink_snapshot(
        &self,
    ) -> Option<crate::cash_quantity::cash_event_sink::SinkSnapshot> {
        match self {
            Self::Cash(a) => a.sink_snapshot(),
            _ => None,
        }
    }
    pub(super) fn terminal_order_known(&self, id: &str) -> Result<bool, ReducerError> {
        match self {
            Self::Cash(a) => a.terminal_order_known(id),
            _ => Ok(false),
        }
    }
    pub(super) fn preflight_sink_identity(
        &self,
        domain: &str,
        id: &str,
        payload: &str,
    ) -> Result<crate::cash_quantity::cash_event_sink::SinkOutcome, ReducerError> {
        match self {
            Self::Cash(a) => a.preflight_sink_identity(domain, id, payload),
            _ => Err(ReducerError::InvalidValue("perpetual_sink_not_connected")),
        }
    }
    pub(super) fn record_sink_identity(
        &mut self,
        domain: &str,
        id: &str,
        payload: &str,
    ) -> Result<(), ReducerError> {
        match self {
            Self::Cash(a) => a.record_sink_identity(domain, id, payload).map(|_| ()),
            _ => Err(ReducerError::InvalidValue("perpetual_sink_not_connected")),
        }
    }
    pub(super) fn planning(&self) -> Result<PlanningAccount,MatcherError> {
        match self {
            Self::Cash(a) => {
                if a.wallet().stock_policy().map_err(MatcherError::Reducer)?.is_some() {
                    return crate::stock_margin::StockPlanning::new(a).map(PlanningAccount::Stock).map_err(MatcherError::Reducer);
                }
                let p = a.position();
                Ok(PlanningAccount::Cash {
                    cash: a.cash(),
                    quantity: p.quantity,
                    basis: p.gross_basis,
                    entry_fees: p.entry_fee_pool,
                })
            }
            Self::Perpetual(a) => Ok(PlanningAccount::Perpetual(a.planning_copy())),
        }
    }
}

#[expect(clippy::large_enum_variant, reason = "Keep owned reducer state inline on the per-event execution path")]
pub(super) enum PlanningAccount {
    Stock(crate::stock_margin::StockPlanning),
    Cash {
        cash: Atom,
        quantity: Atom,
        basis: Atom,
        entry_fees: Atom,
    },
    Perpetual(PerpetualAccount),
}
impl PlanningAccount {
    #[expect(clippy::too_many_arguments, reason = "Keep quantities, balances, costs and provenance explicit at the accounting boundary")]
    pub(super) fn affordable(
        &self,
        order: &OrderState,
        maximum: Atom,
        price: Atom,
        other_cash: Atom,
        other_margin: Atom,
        scales: &ScaleSpec,
        fee: &DeterministicFeeModel,
        time: i64,raw_quote:Atom,
    ) -> Result<Atom, MatcherError> {
        match self {
            Self::Stock(a) => {
                let reducing=a.quantity!=0 && a.quantity.signum()!=if order.side==Side::Buy {1}else{-1};
                let maximum=if reducing {maximum.min(a.quantity.checked_abs().ok_or(MatcherError::Reducer(ReducerError::Overflow))?)}else{maximum};
                let mut low=0;let mut high=maximum/scales.quantity_increment;
                while low<high {
                    let mid=low+(high-low+1)/2;let q=mid*scales.quantity_increment;
                    if a.permits(order.side,q,price,fill_fee(price,q,scales,fee)?,other_cash,other_margin,scales,raw_quote).map_err(MatcherError::Reducer)? {low=mid}else{high=mid-1}
                }
                Ok(low*scales.quantity_increment)
            },
            Self::Cash { cash, .. } => match order.side {
                Side::Buy => affordable_quantity(
                    price,
                    maximum,
                    cash.checked_sub(other_cash)
                        .ok_or(MatcherError::Reducer(ReducerError::Overflow))?
                        .min(order.cash_budget_limit_atoms.map(|budget|budget.checked_sub(order.cash_budget_spent_atoms).ok_or(MatcherError::Reducer(ReducerError::Overflow))).transpose()?.unwrap_or(i64::MAX)),
                    scales,
                    fee,
                ),
                Side::Sell => Ok(maximum),
            },
            Self::Perpetual(a) => {
                let s = a.snapshot().map_err(perp_error)?;
                if order.reduce_only {
                    return Ok(
                        if (s.quantity > 0 && order.side == Side::Sell)
                            || (s.quantity < 0 && order.side == Side::Buy)
                        {
                            maximum.min(
                                s.quantity
                                    .checked_abs()
                                    .ok_or(MatcherError::Reducer(ReducerError::Overflow))?,
                            )
                        } else {
                            0
                        },
                    );
                }
                // Validate mark freshness even when the account has no budget.
                a.order_reserve(
                    order.side,
                    scales.quantity_increment,
                    price,
                    fill_fee(price, scales.quantity_increment, scales, fee)?,
                    time,
                )
                .map_err(perp_error)?;
                if s.liquidation_required {
                    return Ok(0);
                }
                let available = s
                    .available_after_position_margin
                    .checked_sub(other_margin)
                    .ok_or(MatcherError::Reducer(ReducerError::Overflow))?;
                let mut low = 0;
                let mut high = maximum / scales.quantity_increment;
                while low < high {
                    let middle = low + (high - low) / 2 + (high - low) % 2;
                    let q = middle * scales.quantity_increment;
                    let needed = a
                        .order_reserve(order.side, q, price, fill_fee(price, q, scales, fee)?, time)
                        .map_err(perp_error)?;
                    if needed <= available {
                        low = middle
                    } else {
                        high = middle - 1
                    }
                }
                Ok(low * scales.quantity_increment)
            }
        }
    }
    #[expect(clippy::too_many_arguments, reason = "Keep quantities, balances, costs and provenance explicit at the accounting boundary")]
    pub(super) fn fill(
        &mut self,
        side: Side,
        q: Atom,
        price: Atom,
        fee: Atom,
        scales: &ScaleSpec,
        key: &EventKey,
        id: &str,
    ) -> Result<(), MatcherError> {
        match self {
            Self::Stock(a)=>a.apply(side,q,price,fee,scales).map_err(MatcherError::Reducer)?,
            Self::Cash {
                cash,
                quantity,
                basis,
                entry_fees,
            } => {
                let overflow = || MatcherError::Reducer(ReducerError::Overflow);
                let gross =
                    price_quantity_to_money(price, q, scales).map_err(MatcherError::Reducer)?;
                let net = gross.checked_sub(fee).ok_or_else(overflow)?;
                match side {
                    Side::Buy => {
                        *quantity = quantity.checked_add(q).ok_or_else(overflow)?;
                        *basis = basis.checked_add(gross).ok_or_else(overflow)?;
                        *entry_fees = entry_fees.checked_add(fee).ok_or_else(overflow)?;
                        *cash = cash
                            .checked_sub(gross.checked_add(fee).ok_or_else(overflow)?)
                            .ok_or_else(overflow)?;
                    }
                    Side::Sell => {
                        let sold_basis = if q == *quantity {
                            *basis
                        } else {
                            floor_mul_div_planning(*basis, q, *quantity)?
                        };
                        let sold_fee = if q == *quantity {
                            *entry_fees
                        } else {
                            floor_mul_div_planning(*entry_fees, q, *quantity)?
                        };
                        *quantity = quantity.checked_sub(q).ok_or_else(overflow)?;
                        *basis = basis.checked_sub(sold_basis).ok_or_else(overflow)?;
                        *entry_fees = entry_fees.checked_sub(sold_fee).ok_or_else(overflow)?;
                        *cash = cash.checked_add(net).ok_or_else(overflow)?;
                    }
                }
                if *cash < 0 {
                    return Err(MatcherError::InsufficientAvailableCash);
                }
            }
            Self::Perpetual(a) => {
                let seq = a.last_key().map_or(Ok(key.sequence), |(_, seq)| {
                    seq.checked_add(1)
                        .map(|s| s.max(key.sequence))
                        .ok_or(MatcherError::Reducer(ReducerError::Overflow))
                })?;
                a.apply(perp::Event {
                    envelope: EventEnvelope {
                        event_id: format!("planning:{id}"),
                        effective_time: key.effective_time,
                        sequence: seq,
                        identity: a.identity().clone(),
                    },
                    kind: perp::EventKind::Fill {
                        order_id: id.into(),
                        fill_id: format!("planning:{id}"),
                        side,
                        quantity: q,
                        price,
                        fee,
                    },
                })
                .map_err(perp_error)?;
            }
        }
        Ok(())
    }
}
