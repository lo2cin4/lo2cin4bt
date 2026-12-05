//! Expiring-contract accounting on the shared exact journal.
use crate::cash_quantity::cash_event_sink::execution_journal::{ExecutionJournal, JournalHead};
use crate::cash_quantity::{ReducerIdentity, ScaleSpec};
use crate::futures_lot_rank::{
    calendar_deviation, opposite_hedge, plan_orders, rank_previous, DriftSleeve, Lot,
    LotAllocation, LotId, NavObservation, TimedDeviation,
};
use crate::unified_ledger::{
    Book, ClosingBalance, EventKind, Journal, JournalEvent, OpeningBalance, Posting, Unit,
};
use crate::unified_target_intent::{
    DecisionClock, ExecutionAt, ExecutionPhase, IntentBinding, UnifiedTargetIntent,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path};

type Atom = i128;
type Error = &'static str;
const OVERFLOW: Error = "futures atom arithmetic overflow";
const MARGIN_SCALE: Atom = 10_000;
pub(crate) const SESSION_CUTOFF_CODE: &str = "invalid_futures_session_cutoff";
pub(crate) const SESSION_CUTOFF_MESSAGE: &str =
    "futures cutoff is outside the official sealed opening and closing timestamps";

struct SessionWindow {
    open_ns: i64,
    close_ns: i64,
}

/// A plan that has been checked against the authoritative session rows.
#[derive(Clone, Copy)]
pub(crate) struct BoundPlan<'a> {
    plan: &'a FuturePlan,
    evidence: &'a FutureEvidence,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum SealedReplayError {
    #[error("{0}")]
    Bundle(String),
    #[error("{0}")]
    Evidence(&'static str),
}

impl SealedReplayError {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::Evidence(SESSION_CUTOFF_MESSAGE) => SESSION_CUTOFF_CODE,
            Self::Evidence(_) => "invalid_expiring_futures_evidence",
            Self::Bundle(_) => "invalid_bundle",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FutureTerms {
    pub instrument: String,
    pub currency: String,
    pub underlying: String,
    /// Integral money atom multiplier on the explicit price/quantity grid.
    pub multiplier: i64,
    pub tick: i64,
    pub lot: i64,
    pub expiry_ns: i64,
    pub settlement: Settlement,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Settlement {
    Cash,
    Physical { underlying_units_per_contract: i64 },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FutureAccount {
    pub wallet: String,
    pub currency: String,
    pub starting_cash_atoms: i64,
    pub initial_margin_bps: u16,
    pub maintenance_margin_bps: u16,
    pub fee_per_contract_atoms: i64,
    pub max_positions: usize,
    pub max_gross_bps: u32,
    pub allow_short: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FuturePlan {
    pub account: FutureAccount,
    pub contracts: Vec<FutureTerms>,
    pub calendar_id: String,
    pub strategy_id: String,
    pub operations: Vec<Operation>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Operation {
    pub id: String,
    pub cutoff_ns: i64,
    pub sequence: u64,
    pub session: String,
    pub action: Action,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Action {
    Target {
        instrument: String,
        quantity: i64,
        quote: String,
    },
    Lots {
        instrument: String,
        quote: String,
        targets: Vec<LotTarget>,
        ranking: Option<Formation>,
    },
    Hedge {
        first: HedgeLeg,
        second: HedgeLeg,
        signal: HedgeSignal,
    },
    Mark {
        instrument: String,
        quote: String,
    },
    Settle {
        instrument: String,
        settlement: String,
    },
    Expire {
        instrument: String,
        settlement: String,
        delivery_invoice: Option<String>,
    },
    Roll {
        from: String,
        to: String,
        close_quote: String,
        open_quote: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LotTarget {
    strategy: String,
    formation_period: i64,
    lot_id: String,
    quantity: i64,
    expires_ns: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Formation {
    schedule: Vec<i64>,
    period: i64,
    universe: std::collections::BTreeSet<String>,
    count: usize,
    quantity_per_lot: i64,
    expires_ns: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HedgeLeg {
    instrument: String,
    quote: String,
    contracts: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum HedgeSignal {
    Drift {
        book_id: String,
        observation: String,
        target_microweight: i64,
        tolerances: Vec<i64>,
    },
    Calendar {
        history: String,
        last_sessions: usize,
        lag_sessions: usize,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Growth {
    session: String,
    left: i64,
    right: i64,
    source_ns: i64,
    available_ns: i64,
}

#[derive(Clone, Debug)]
struct SleeveBook {
    last_session: Option<String>,
    sleeves: Vec<DriftSleeve>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PriceKind {
    Execution,
    Mark,
    Settlement,
    DeliveryInvoice,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Price {
    pub instrument: String,
    pub price_atoms: i64,
    pub kind: PriceKind,
    pub session: String,
    pub source_ns: i64,
    pub available_ns: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FutureEvidence {
    pub calendar_id: String,
    /// The exact ordered official session labels and their exclusive cutoff.
    pub sessions: BTreeMap<String, i64>,
    pub prices: BTreeMap<String, Price>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub strategy_nav: Vec<NavObservation>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub growth: BTreeMap<String, Growth>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub deviations: BTreeMap<String, BTreeMap<String, TimedDeviation>>,
}

impl FuturePlan {
    pub(crate) fn prepare(&self) -> Result<(), Error> {
        let account = &self.account;
        if account.wallet.trim().is_empty()
            || account.currency.trim().is_empty()
            || self.strategy_id.trim().is_empty()
            || account.starting_cash_atoms <= 0
            || account.fee_per_contract_atoms < 0
            || account.max_positions == 0
            || account.max_positions > self.contracts.len()
            || account.max_gross_bps == 0
            || u64::from(account.max_gross_bps) * u64::from(account.initial_margin_bps)
                > 100_000_000
            || account.maintenance_margin_bps == 0
            || account.initial_margin_bps < account.maintenance_margin_bps
            || Atom::from(account.initial_margin_bps) > MARGIN_SCALE
            || self.calendar_id.trim().is_empty()
            || self.contracts.is_empty()
            || self.operations.is_empty()
            || self.operations.len() > 100_000
        {
            return Err("invalid futures account, calendar or operation count");
        }
        let mut symbols = BTreeMap::new();
        for terms in &self.contracts {
            if terms.instrument.trim().is_empty()
                || terms.underlying.trim().is_empty()
                || terms.instrument == terms.underlying
                || terms.currency != account.currency
                || terms.multiplier <= 0
                || terms.tick <= 0
                || terms.lot <= 0
                || terms.expiry_ns <= 0
                || matches!(terms.settlement, Settlement::Physical { underlying_units_per_contract } if underlying_units_per_contract <= 0)
                || symbols.insert(terms.instrument.as_str(), terms).is_some()
            {
                return Err("invalid or duplicate expiring instrument terms");
            }
        }
        if symbols
            .values()
            .any(|terms| symbols.contains_key(terms.underlying.as_str()))
        {
            return Err("delivery underlying aliases a futures contract");
        }
        let mut ids = std::collections::BTreeSet::new();
        let mut direct_symbols = std::collections::BTreeSet::new();
        let mut lot_symbols = std::collections::BTreeSet::new();
        let mut previous = None;
        for op in &self.operations {
            let key = (op.cutoff_ns, op.sequence);
            if crate::exchange_calendar::parse_strict_iso_date(&op.session).is_err()
                || op.id.trim().is_empty()
                || op.id.len() > 160
                || !ids.insert(op.id.as_str())
                || op.cutoff_ns <= 0
                || op.sequence > (u64::MAX - 7) / 8
                || previous.is_some_and(|last| key <= last)
            {
                return Err("invalid or unordered futures operation identity");
            }
            previous = Some(key);
            let contract = |s: &str| symbols.get(s).copied().ok_or("unknown futures instrument");
            match &op.action {
                Action::Target {
                    instrument,
                    quantity,
                    quote,
                } => {
                    direct_symbols.insert(instrument);
                    let spec = contract(instrument)?;
                    if (!account.allow_short && *quantity < 0)
                        || quantity % spec.lot != 0
                        || quote.is_empty()
                        || op.cutoff_ns >= spec.expiry_ns
                    {
                        return Err("ineligible futures target");
                    }
                }
                Action::Lots {
                    instrument,
                    quote,
                    targets,
                    ranking,
                } => {
                    lot_symbols.insert(instrument);
                    let spec = contract(instrument)?;
                    if op.cutoff_ns >= spec.expiry_ns
                        || quote.is_empty()
                        || targets.len() > 5_000
                        || (ranking.is_some() && !targets.is_empty())
                        || targets.iter().any(|t| {
                            t.strategy.trim().is_empty()
                                || t.lot_id.trim().is_empty()
                                || (!account.allow_short && t.quantity < 0)
                                || t.quantity % spec.lot != 0
                                || t.expires_ns <= op.cutoff_ns
                                || t.expires_ns >= spec.expiry_ns
                        })
                        || ranking.as_ref().is_some_and(|r| {
                            r.quantity_per_lot == 0
                                || (!account.allow_short && r.quantity_per_lot < 0)
                                || r.quantity_per_lot % spec.lot != 0
                                || r.count == 0
                                || r.count > r.universe.len()
                                || r.universe.len() > 5_000
                                || r.schedule
                                    .binary_search(&r.period)
                                    .ok()
                                    .is_none_or(|index| index == 0)
                                || r.schedule.windows(2).any(|pair| pair[0] >= pair[1])
                                || r.expires_ns <= op.cutoff_ns
                                || r.expires_ns >= spec.expiry_ns
                        })
                    {
                        return Err("invalid lot formation");
                    }
                }
                Action::Hedge {
                    first,
                    second,
                    signal,
                } => {
                    if !account.allow_short || first.instrument == second.instrument {
                        return Err("hedge legs use one futures contract");
                    }
                    for leg in [first, second] {
                        let spec = contract(&leg.instrument)?;
                        direct_symbols.insert(&leg.instrument);
                        if leg.quote.is_empty()
                            || leg.contracts <= 0
                            || leg.contracts % spec.lot != 0
                            || spec.expiry_ns <= op.cutoff_ns
                        {
                            return Err("invalid futures hedge leg");
                        }
                    }
                    match signal {
                        HedgeSignal::Drift {
                            book_id,
                            observation,
                            target_microweight,
                            tolerances,
                        } => {
                            if book_id.is_empty()
                                || observation.is_empty()
                                || !(0..=1_000_000).contains(target_microweight)
                                || tolerances.is_empty()
                                || tolerances.len() > 1_024
                                || tolerances.iter().any(|x| !(0..=1_000_000).contains(x))
                            {
                                return Err("invalid futures hedge drift policy");
                            }
                        }
                        HedgeSignal::Calendar {
                            history,
                            last_sessions,
                            lag_sessions,
                        } => {
                            if history.is_empty()
                                || !(1..=31).contains(last_sessions)
                                || !(1..=366).contains(lag_sessions)
                            {
                                return Err("invalid futures hedge calendar policy");
                            }
                        }
                    }
                }
                Action::Mark { instrument, quote } => {
                    if op.cutoff_ns >= contract(instrument)?.expiry_ns || quote.is_empty() {
                        return Err("ineligible futures mark");
                    }
                }
                Action::Settle {
                    instrument,
                    settlement,
                } => {
                    if op.cutoff_ns >= contract(instrument)?.expiry_ns || settlement.is_empty() {
                        return Err("ineligible daily futures settlement");
                    }
                }
                Action::Expire {
                    instrument,
                    settlement,
                    delivery_invoice,
                } => {
                    let spec = contract(instrument)?;
                    if op.cutoff_ns != spec.expiry_ns
                        || settlement.is_empty()
                        || match spec.settlement {
                            Settlement::Cash => delivery_invoice.is_some(),
                            Settlement::Physical { .. } => {
                                delivery_invoice.as_ref().is_none_or(String::is_empty)
                            }
                        }
                    {
                        return Err("ineligible futures expiry or delivery invoice");
                    }
                }
                Action::Roll {
                    from,
                    to,
                    close_quote,
                    open_quote,
                } => {
                    direct_symbols.extend([from, to]);
                    let a = contract(from)?;
                    let b = contract(to)?;
                    if a.expiry_ns <= op.cutoff_ns
                        || b.expiry_ns <= a.expiry_ns
                        || a.underlying != b.underlying
                        || close_quote.is_empty()
                        || open_quote.is_empty()
                    {
                        return Err("ineligible futures roll");
                    }
                }
            }
        }
        if !lot_symbols.is_disjoint(&direct_symbols) {
            return Err("ambiguous direct and multi-lot targets");
        }
        Ok(())
    }

    fn bind<'a>(
        &'a self,
        evidence: &'a FutureEvidence,
        official_sessions: &BTreeMap<String, SessionWindow>,
    ) -> Result<BoundPlan<'a>, Error> {
        self.prepare()?;
        if evidence.calendar_id != self.calendar_id
            || evidence.sessions.is_empty()
            || evidence.sessions.len() > 30_000
            || evidence.prices.len() > 400_000
            || evidence.strategy_nav.len() > 500_000
            || evidence.sessions.iter().any(|(label, ns)| {
                *ns <= 0 || crate::exchange_calendar::parse_strict_iso_date(label).is_err()
            })
        {
            return Err("missing or invalid sealed futures calendar");
        }
        if official_sessions
            .values()
            .any(|window| window.open_ns > window.close_ns)
        {
            return Err("invalid official sealed futures session window");
        }
        if !official_sessions
            .iter()
            .map(|(label, window)| (label, window.close_ns))
            .eq(evidence
                .sessions
                .iter()
                .map(|(label, close)| (label, *close)))
        {
            return Err("futures schedule differs from official sealed sessions");
        }
        let mut previous = 0;
        for window in official_sessions.values() {
            if window.close_ns <= previous {
                return Err("unordered sealed futures calendar");
            }
            previous = window.close_ns;
        }
        let mut settlements = BTreeMap::new();
        let mut held = BTreeMap::<String, i64>::new();
        let mut lots = BTreeMap::new();
        let mut drift = BTreeMap::new();
        let mut session = "";
        for op in &self.operations {
            let window = official_sessions
                .get(&op.session)
                .ok_or("missing futures session")?;
            let close = window.close_ns;
            if !(window.open_ns..=close).contains(&op.cutoff_ns) {
                return Err(SESSION_CUTOFF_MESSAGE);
            }
            if op.session != session {
                if op.session.as_str() <= session {
                    return Err("unordered futures operations by session");
                }
                if !session.is_empty()
                    && held
                        .keys()
                        .any(|symbol| !settlements.contains_key(&(session, symbol.as_str())))
                {
                    return Err("missing daily settlement for held futures");
                }
                if !session.is_empty()
                    && official_sessions
                        .range::<str, _>((
                            std::ops::Bound::Excluded(session),
                            std::ops::Bound::Excluded(op.session.as_str()),
                        ))
                        .next()
                        .is_some()
                    && !held.is_empty()
                {
                    return Err("missing official held futures session");
                }
                session = &op.session;
            }
            if self
                .contracts
                .iter()
                .any(|c| held.contains_key(&c.instrument) && c.expiry_ns < op.cutoff_ns)
            {
                return Err("required futures expiry missing");
            }
            if lots.values().any(|lot: &Lot| lot.expires_ns < op.cutoff_ns) {
                return Err("required lot expiry missing before next cutoff");
            }
            let require = |id: &str, instrument: &str, kind| {
                let price = evidence.price(id, instrument, op, kind)?;
                if kind != PriceKind::DeliveryInvoice {
                    let terms = self
                        .contracts
                        .iter()
                        .find(|terms| terms.instrument == instrument)
                        .ok_or("unknown price instrument")?;
                    if price % terms.tick != 0 {
                        return Err("sealed price outside tick grid");
                    }
                }
                Ok(price)
            };
            match &op.action {
                Action::Target {
                    instrument,
                    quantity,
                    quote,
                } => {
                    require(quote, instrument, PriceKind::Execution)?;
                    if *quantity != 0 {
                        held.insert(instrument.clone(), *quantity);
                    } else {
                        held.remove(instrument);
                    }
                }
                Action::Lots {
                    instrument,
                    quote,
                    targets,
                    ranking,
                } => {
                    require(quote, instrument, PriceKind::Execution)?;
                    let order = self.resolve_lots(
                        op,
                        instrument,
                        targets,
                        ranking.as_ref(),
                        evidence,
                        &lots,
                    )?;
                    let (qty, _) = self.complete_lots(order.as_ref(), instrument, &mut lots)?;
                    if qty == 0 {
                        held.remove(instrument);
                    } else {
                        held.insert(instrument.clone(), qty);
                    }
                }
                Action::Hedge {
                    first,
                    second,
                    signal,
                } => {
                    if let Some((a, b)) = evidence.hedge(op, signal, &mut drift)? {
                        for (leg, direction) in [(first, a), (second, b)] {
                            require(&leg.quote, &leg.instrument, PriceKind::Execution)?;
                            let qty = leg.contracts.checked_mul(direction).ok_or(OVERFLOW)?;
                            if qty == 0 {
                                held.remove(&leg.instrument);
                            } else {
                                held.insert(leg.instrument.clone(), qty);
                            }
                        }
                    }
                }
                Action::Mark { instrument, quote } => {
                    require(quote, instrument, PriceKind::Mark)?;
                }
                Action::Settle {
                    instrument,
                    settlement,
                }
                | Action::Expire {
                    instrument,
                    settlement,
                    delivery_invoice: None,
                } => {
                    require(settlement, instrument, PriceKind::Settlement)?;
                    if settlements
                        .insert((session, instrument.as_str()), ())
                        .is_some()
                        || close != op.cutoff_ns
                    {
                        return Err("duplicate or off-clock daily futures settlement");
                    }
                    if matches!(op.action, Action::Expire { .. }) {
                        if lots.keys().any(|lot| &lot.instrument == instrument) {
                            return Err("lot expiry was not executed before contract expiry");
                        }
                        held.remove(instrument);
                    }
                }
                Action::Expire {
                    instrument,
                    settlement,
                    delivery_invoice: Some(invoice),
                } => {
                    require(settlement, instrument, PriceKind::Settlement)?;
                    let terms = self
                        .contracts
                        .iter()
                        .find(|x| &x.instrument == instrument)
                        .ok_or("unknown expiry contract")?;
                    require(invoice, &terms.underlying, PriceKind::DeliveryInvoice)?;
                    if settlements
                        .insert((session, instrument.as_str()), ())
                        .is_some()
                        || close != op.cutoff_ns
                    {
                        return Err("duplicate or off-clock daily futures expiry");
                    }
                    if lots.keys().any(|lot| &lot.instrument == instrument) {
                        return Err("lot expiry was not executed before delivery");
                    }
                    held.remove(instrument);
                }
                Action::Roll {
                    from,
                    to,
                    close_quote,
                    open_quote,
                } => {
                    require(close_quote, from, PriceKind::Execution)?;
                    require(open_quote, to, PriceKind::Execution)?;
                    let quantity = held.remove(from).ok_or("roll source is flat")?;
                    if held.insert(to.clone(), quantity).is_some() {
                        return Err("roll destination is already held");
                    }
                }
            }
        }
        let terminal = self
            .operations
            .last()
            .ok_or("missing futures operations")?
            .cutoff_ns;
        if self
            .contracts
            .iter()
            .any(|c| held.contains_key(&c.instrument) && c.expiry_ns <= terminal)
        {
            return Err("required futures terminal expiry missing");
        }
        if held
            .keys()
            .any(|symbol| !settlements.contains_key(&(session, symbol.as_str())))
        {
            return Err("missing terminal futures settlement");
        }
        if lots.values().any(|lot| lot.expires_ns <= terminal) {
            return Err("missing required lot expiry");
        }
        Ok(BoundPlan {
            plan: self,
            evidence,
        })
    }

    fn resolve_lots(
        &self,
        op: &Operation,
        instrument: &str,
        targets: &[LotTarget],
        rank: Option<&Formation>,
        evidence: &FutureEvidence,
        book: &BTreeMap<LotId, Lot>,
    ) -> Result<Option<crate::futures_lot_rank::NettedOrder>, Error> {
        let ranked;
        let targets = if let Some(rank) = rank {
            ranked = rank_previous(
                &rank.schedule,
                rank.period,
                op.cutoff_ns,
                &rank.universe,
                rank.count,
                &evidence.strategy_nav,
            )?
            .into_iter()
            .map(|strategy| LotTarget {
                strategy,
                formation_period: rank.period,
                lot_id: rank.period.to_string(),
                quantity: rank.quantity_per_lot,
                expires_ns: rank.expires_ns,
            })
            .collect::<Vec<_>>();
            ranked.as_slice()
        } else {
            targets
        };
        let mut next = BTreeMap::new();
        for t in targets {
            let id = LotId {
                wallet: self.account.wallet.clone(),
                instrument: instrument.to_owned(),
                strategy: t.strategy.clone(),
                formation_period: t.formation_period,
                lot_id: t.lot_id.clone(),
            };
            if next
                .insert(
                    id,
                    Lot {
                        quantity: Atom::from(t.quantity),
                        expires_ns: t.expires_ns,
                    },
                )
                .is_some()
            {
                return Err("duplicate lot target");
            }
        }
        let current = book
            .iter()
            .filter(|(id, _)| id.instrument == instrument)
            .map(|(id, lot)| (id.clone(), *lot))
            .collect::<BTreeMap<_, _>>();
        let mut orders = plan_orders(op.cutoff_ns, &current, &next)?;
        if let Some(order) = orders.last_mut() {
            order.bind_new_expiries(&next);
        }
        Ok(orders.pop())
    }

    fn complete_lots(
        &self,
        order: Option<&crate::futures_lot_rank::NettedOrder>,
        instrument: &str,
        book: &mut BTreeMap<LotId, Lot>,
    ) -> Result<(i64, Vec<LotAllocation>), Error> {
        let mut rows = vec![];
        if let Some(order) = order {
            let fee = order
                .quantity
                .checked_abs()
                .and_then(|n| n.checked_mul(Atom::from(self.account.fee_per_contract_atoms)))
                .ok_or(OVERFLOW)?;
            rows = order.allocate(order.quantity, fee)?;
            for row in &rows {
                if row.closing_quantity == 0 {
                    book.remove(&row.id);
                } else {
                    let expiry = book
                        .get(&row.id)
                        .map(|x| x.expires_ns)
                        .or_else(|| order.expiry(&row.id))
                        .ok_or("lot expiry missing")?;
                    book.insert(
                        row.id.clone(),
                        Lot {
                            quantity: row.closing_quantity,
                            expires_ns: expiry,
                        },
                    );
                }
            }
        }
        let qty = book
            .iter()
            .filter(|(key, _)| key.instrument == instrument)
            .try_fold(0_i128, |sum, (_, lot)| {
                sum.checked_add(lot.quantity).ok_or(OVERFLOW)
            })?;
        Ok((i64::try_from(qty).map_err(|_| OVERFLOW)?, rows))
    }
}

impl FutureEvidence {
    fn hedge(
        &self,
        op: &Operation,
        signal: &HedgeSignal,
        drift: &mut BTreeMap<String, SleeveBook>,
    ) -> Result<Option<(i64, i64)>, Error> {
        let value = match signal {
            HedgeSignal::Drift {
                book_id,
                observation,
                target_microweight,
                tolerances,
            } => {
                let row = self
                    .growth
                    .get(observation)
                    .ok_or("missing sealed drift growth inputs")?;
                if row.session != op.session {
                    return Err("drift growth session differs");
                }
                let book = drift.entry(book_id.clone()).or_insert_with(|| SleeveBook {
                    last_session: None,
                    sleeves: tolerances
                        .iter()
                        .map(|t| DriftSleeve {
                            target_microweight: *target_microweight,
                            actual_microweight: *target_microweight,
                            tolerance_microweight: *t,
                        })
                        .collect(),
                });
                if book
                    .last_session
                    .as_ref()
                    .is_some_and(|prior| prior >= &op.session)
                    || book.sleeves.len() != tolerances.len()
                    || book.sleeves.iter().zip(tolerances).any(|(s, t)| {
                        s.target_microweight != *target_microweight || s.tolerance_microweight != *t
                    })
                {
                    return Err("drift state or clock redefinition");
                }
                let total = book.sleeves.iter_mut().try_fold(0_i128, |sum, sleeve| {
                    let deviation = sleeve.observe(
                        row.left,
                        row.right,
                        row.source_ns,
                        row.available_ns,
                        op.cutoff_ns,
                    )?;
                    sum.checked_add(Atom::from(deviation)).ok_or(OVERFLOW)
                })?;
                book.last_session = Some(op.session.clone());
                total
            }
            HedgeSignal::Calendar {
                history,
                last_sessions,
                lag_sessions,
            } => {
                use crate::exchange_calendar::{
                    parse_strict_iso_date, ExchangeCalendar, ExchangeCalendarId,
                };
                let id = ExchangeCalendarId::parse_strict(&self.calendar_id)
                    .map_err(|_| "unsupported hedge calendar")?;
                if !matches!(id, ExchangeCalendarId::Xnys | ExchangeCalendarId::Xhkg) {
                    return Err("calendar hedge requires a governed statutory holiday calendar");
                }
                let history = self
                    .deviations
                    .get(history)
                    .ok_or("missing sealed deviation history")?
                    .iter()
                    .map(|(date, value)| {
                        parse_strict_iso_date(date)
                            .map(|date| (date, *value))
                            .map_err(|_| "invalid deviation history label")
                    })
                    .collect::<Result<BTreeMap<_, _>, _>>()?;
                let session =
                    parse_strict_iso_date(&op.session).map_err(|_| "invalid hedge session")?;
                let Some(value) = calendar_deviation(
                    &ExchangeCalendar::new(id),
                    session,
                    *last_sessions,
                    *lag_sessions,
                    op.cutoff_ns,
                    &history,
                )?
                else {
                    return Ok(None);
                };
                Atom::from(value)
            }
        };
        Ok(Some(opposite_hedge(value)))
    }

    fn price(
        &self,
        id: &str,
        instrument: &str,
        op: &Operation,
        kind: PriceKind,
    ) -> Result<i64, Error> {
        let row = self.prices.get(id).ok_or("missing sealed futures price")?;
        if row.kind != kind
            || row.instrument != instrument
            || row.session != op.session
            || row.price_atoms <= 0
        {
            return Err("sealed futures price has wrong identity");
        }
        crate::unified_target_intent::validate_clock(
            row.source_ns,
            row.available_ns,
            ExecutionAt::Instant(op.cutoff_ns),
            false,
        )?;
        Ok(row.price_atoms)
    }
}

#[derive(Clone, Debug, Default)]
struct Position {
    quantity: i64,
    basis_atoms: Atom,
    mark: i64,
}
#[derive(Clone, Debug, Default)]
struct Delivery {
    units: Atom,
    inventory_atoms: Atom,
}
#[derive(Clone, Debug)]
struct State {
    cash: Atom,
    positions: BTreeMap<String, Position>,
    delivery: BTreeMap<String, Delivery>,
    lots: BTreeMap<LotId, Lot>,
    drift: BTreeMap<String, SleeveBook>,
}

impl State {
    fn assets(&self, terms: &BTreeMap<&str, &FutureTerms>) -> Result<Atom, Error> {
        let mut assets = 0_i128;
        for (symbol, position) in &self.positions {
            let mark = notional(
                position.quantity,
                position.mark,
                terms[symbol.as_str()].multiplier,
            )?;
            assets = assets
                .checked_add(mark.checked_sub(position.basis_atoms).ok_or(OVERFLOW)?)
                .ok_or(OVERFLOW)?;
        }
        self.delivery.values().try_fold(assets, |total, x| {
            total.checked_add(x.inventory_atoms).ok_or(OVERFLOW)
        })
    }
    fn gross_exposure(&self, terms: &BTreeMap<&str, &FutureTerms>) -> Result<Atom, Error> {
        self.positions.iter().try_fold(0_i128, |sum, (symbol, p)| {
            let gross = notional(p.quantity, p.mark, terms[symbol.as_str()].multiplier)?
                .checked_abs()
                .ok_or(OVERFLOW)?;
            sum.checked_add(gross).ok_or(OVERFLOW)
        })
    }

    fn margin(&self, terms: &BTreeMap<&str, &FutureTerms>, bps: u16) -> Result<Atom, Error> {
        self.positions.iter().try_fold(0_i128, |sum, (symbol, x)| {
            let gross = notional(x.quantity, x.mark, terms[symbol.as_str()].multiplier)?
                .checked_abs()
                .ok_or(OVERFLOW)?;
            let numerator = gross.checked_mul(Atom::from(bps)).ok_or(OVERFLOW)?;
            sum.checked_add(numerator.checked_add(MARGIN_SCALE - 1).ok_or(OVERFLOW)? / MARGIN_SCALE)
                .ok_or(OVERFLOW)
        })
    }
}

pub(crate) fn notional(quantity: i64, price: i64, multiplier: i64) -> Result<Atom, Error> {
    Atom::from(quantity)
        .checked_mul(Atom::from(price))
        .and_then(|n| n.checked_mul(Atom::from(multiplier)))
        .ok_or(OVERFLOW)
}

fn changes(
    old: &State,
    next: &State,
    terms: &BTreeMap<&str, &FutureTerms>,
    account: &FutureAccount,
    op: &Operation,
    entries: &mut Vec<JournalEvent>,
    kind: EventKind,
) -> Result<(), Error> {
    let mut postings = Vec::new();
    let mut pair = |unit: Unit, book, contra, atoms: Atom| -> Result<(), Error> {
        if atoms != 0 {
            postings.push(Posting {
                wallet: account.wallet.clone(),
                unit: unit.clone(),
                book,
                atoms,
            });
            postings.push(Posting {
                wallet: account.wallet.clone(),
                unit,
                book: contra,
                atoms: atoms.checked_neg().ok_or(OVERFLOW)?,
            });
        }
        Ok(())
    };
    pair(
        Unit::Money(account.currency.clone()),
        Book::Cash,
        Book::Pnl,
        next.cash.checked_sub(old.cash).ok_or(OVERFLOW)?,
    )?;
    pair(
        Unit::Money(account.currency.clone()),
        Book::MarkedAssets,
        Book::Pnl,
        next.assets(terms)?
            .checked_sub(old.assets(terms)?)
            .ok_or(OVERFLOW)?,
    )?;
    for contract in terms.keys() {
        let qty = |state: &State| {
            state
                .positions
                .get(*contract)
                .map_or(0, |p| Atom::from(p.quantity))
        };
        pair(
            Unit::Quantity((*contract).to_owned()),
            Book::Position,
            Book::Counterparty,
            qty(next) - qty(old),
        )?;
    }
    for (underlying, delivered) in &next.delivery {
        let units = old.delivery.get(underlying).map_or(0, |d| d.units);
        pair(
            Unit::Quantity(underlying.clone()),
            Book::Position,
            Book::Counterparty,
            delivered.units.checked_sub(units).ok_or(OVERFLOW)?,
        )?;
    }
    // No-op economics are still represented by the command record, and
    // only actual changes generate double-entry postings.
    if !postings.is_empty() {
        entries.push(JournalEvent {
            id: format!("{}:{}", op.id, entries.len()),
            timestamp_ns: op.cutoff_ns,
            sequence: op.sequence * 8 + entries.len() as u64,
            kind,
            postings,
        });
    }
    Ok(())
}

struct OperationState<'a> {
    next: State,
    terms: &'a BTreeMap<&'a str, &'a FutureTerms>,
    account: &'a FutureAccount,
    op: &'a Operation,
    entries: Vec<JournalEvent>,
    allocations: Vec<LotAllocation>,
}

impl OperationState<'_> {
    fn price(
        &self,
        evidence: &FutureEvidence,
        id: &str,
        symbol: &str,
        kind: PriceKind,
    ) -> Result<i64, Error> {
        let price = evidence.price(id, symbol, self.op, kind)?;
        if kind != PriceKind::DeliveryInvoice && price % self.terms[symbol].tick != 0 {
            return Err("futures price outside tick grid");
        }
        Ok(price)
    }

    fn apply(
        &mut self,
        kind: EventKind,
        update: impl FnOnce(&mut State) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let old = self.next.clone();
        update(&mut self.next)?;
        changes(
            &old,
            &self.next,
            self.terms,
            self.account,
            self.op,
            &mut self.entries,
            kind,
        )
    }

    fn trade(&mut self, symbol: &str, target: i64, price: i64) -> Result<(), Error> {
        let term = self.terms[symbol];
        let current = self.next.positions.get(symbol).map_or(0, |p| p.quantity);
        if target % term.lot != 0 {
            return Err("target outside futures lot grid");
        }
        let fee_atoms = (Atom::from(target) - Atom::from(current))
            .abs()
            .checked_mul(Atom::from(self.account.fee_per_contract_atoms))
            .ok_or(OVERFLOW)?;
        if current == target {
            return Ok(());
        }
        self.apply(EventKind::Fill, |state| {
            let p = state.positions.entry(symbol.to_owned()).or_default();
            let same_side = current.signum() == target.signum();
            let reducing = if same_side {
                current.unsigned_abs().saturating_sub(target.unsigned_abs())
            } else {
                current.unsigned_abs()
            };
            if reducing != 0 {
                let closed = i64::try_from(Atom::from(reducing) * Atom::from(current.signum()))
                    .map_err(|_| OVERFLOW)?;
                let closed_basis = if closed == current {
                    p.basis_atoms
                } else {
                    p.basis_atoms
                        .checked_mul(Atom::from(reducing))
                        .ok_or(OVERFLOW)?
                        / Atom::from(current.unsigned_abs())
                };
                let realized = notional(closed, price, term.multiplier)?
                    .checked_sub(closed_basis)
                    .ok_or(OVERFLOW)?;
                p.basis_atoms = p.basis_atoms.checked_sub(closed_basis).ok_or(OVERFLOW)?;
                state.cash = state.cash.checked_add(realized).ok_or(OVERFLOW)?;
            }
            let remaining =
                Atom::from(current) - Atom::from(reducing) * Atom::from(current.signum());
            let opened = i64::try_from(Atom::from(target) - remaining).map_err(|_| OVERFLOW)?;
            p.basis_atoms = p
                .basis_atoms
                .checked_add(notional(opened, price, term.multiplier)?)
                .ok_or(OVERFLOW)?;
            p.quantity = target;
            p.mark = price;
            if target == 0 {
                state.positions.remove(symbol);
            }
            Ok(())
        })?;
        self.apply(EventKind::Fee, |state| {
            state.cash = state.cash.checked_sub(fee_atoms).ok_or(OVERFLOW)?;
            Ok(())
        })
    }

    fn settle(&mut self, symbol: &str, price: i64) -> Result<(), Error> {
        let multiplier = self.terms[symbol].multiplier;
        // First journal any price move, then transfer the same amount from unrealized into cash.
        self.apply(EventKind::Mark, |state| {
            if let Some(position) = state.positions.get_mut(symbol) {
                position.mark = price;
            }
            Ok(())
        })?;
        self.apply(EventKind::VariationMargin, |state| {
            if let Some(p) = state.positions.get_mut(symbol) {
                let basis = notional(p.quantity, price, multiplier)?;
                let variation = basis.checked_sub(p.basis_atoms).ok_or(OVERFLOW)?;
                state.cash = state.cash.checked_add(variation).ok_or(OVERFLOW)?;
                p.basis_atoms = basis;
            }
            Ok(())
        })
    }

    fn expire(&mut self, symbol: &str, price: i64, invoice: Option<i64>) -> Result<(), Error> {
        self.settle(symbol, price)?;
        let terms = self.terms[symbol];
        self.apply(EventKind::Expiry, |state| {
            if let Some(position) = state.positions.remove(symbol) {
                if let Settlement::Physical {
                    underlying_units_per_contract,
                } = terms.settlement
                {
                    let qty = Atom::from(position.quantity)
                        .checked_mul(Atom::from(underlying_units_per_contract))
                        .ok_or(OVERFLOW)?;
                    let amount = qty
                        .checked_mul(Atom::from(
                            invoice.ok_or("missing physical delivery invoice")?,
                        ))
                        .ok_or(OVERFLOW)?;
                    let delivered = state.delivery.entry(terms.underlying.clone()).or_default();
                    delivered.units = delivered.units.checked_add(qty).ok_or(OVERFLOW)?;
                    delivered.inventory_atoms = delivered
                        .inventory_atoms
                        .checked_add(amount)
                        .ok_or(OVERFLOW)?;
                    state.cash = state.cash.checked_sub(amount).ok_or(OVERFLOW)?;
                }
            }
            Ok(())
        })
    }
}

struct FutureBook<'a> {
    plan: &'a FuturePlan,
    terms: BTreeMap<&'a str, &'a FutureTerms>,
    evidence: &'a FutureEvidence,
    state: State,
    journal: Journal,
}

impl<'a> FutureBook<'a> {
    fn new(bound: BoundPlan<'a>) -> Result<Self, Error> {
        let BoundPlan { plan, evidence } = bound;
        let cash = Atom::from(plan.account.starting_cash_atoms);
        let journal = Journal::new(
            BTreeMap::from([(
                plan.account.wallet.clone(),
                OpeningBalance {
                    currency: plan.account.currency.clone(),
                    cash,
                    marked_assets: 0,
                },
            )]),
            plan.operations.len() * 8,
        )
        .map_err(|_| "futures ledger initialization")?;
        Ok(Self {
            plan,
            evidence,
            journal,
            terms: plan
                .contracts
                .iter()
                .map(|c| (c.instrument.as_str(), c))
                .collect(),
            state: State {
                cash,
                positions: BTreeMap::new(),
                delivery: BTreeMap::new(),
                lots: BTreeMap::new(),
                drift: BTreeMap::new(),
            },
        })
    }

    fn bound_quantity(
        &self,
        op: &Operation,
        instrument: &str,
        quote: &str,
        quantity: i64,
    ) -> Result<i64, Error> {
        let term = self.terms[instrument];
        let scales = ScaleSpec {
            money_scale: 0,
            price_scale: 0,
            quantity_scale: 0,
            money_increment: 1,
            price_increment: term.tick,
            quantity_increment: term.lot,
        };
        let identity = ReducerIdentity {
            execution_id: "futures".into(),
            candidate_id: self.plan.strategy_id.clone(),
            account_id: self.plan.account.wallet.clone(),
            strategy_id: self.plan.strategy_id.clone(),
            base_currency: term.currency.clone(),
            instrument: term.instrument.clone(),
        };
        let row = self
            .evidence
            .prices
            .get(quote)
            .ok_or("missing execution source")?;
        let mut binding = IntentBinding::new(
            &identity,
            &scales,
            DecisionClock::Observed {
                source_ns: row.source_ns,
                available_ns: row.available_ns,
            },
            ExecutionAt::Close(op.cutoff_ns),
            false,
        );
        binding.expires = Some(ExecutionAt::Instant(term.expiry_ns));
        let intent = UnifiedTargetIntent {
            phase: ExecutionPhase::Close,
            schedule: (),
            weights: quantity,
        };
        intent.compile_quantity(&binding)
    }

    fn prepare_operation(&self, op: &'a Operation) -> Result<OperationState<'_>, Error> {
        let mut staged = OperationState {
            next: self.state.clone(),
            terms: &self.terms,
            account: &self.plan.account,
            op,
            entries: vec![],
            allocations: vec![],
        };
        let mut trade = false;
        match &op.action {
            Action::Target {
                instrument,
                quantity,
                quote,
            } => {
                let price = staged.price(self.evidence, quote, instrument, PriceKind::Execution)?;
                let desired = self.bound_quantity(op, instrument, quote, *quantity)?;
                let prior = self
                    .state
                    .positions
                    .get(instrument)
                    .map_or(0, |p| p.quantity);
                trade = prior.signum() != desired.signum() && desired != 0
                    || desired.unsigned_abs() > prior.unsigned_abs();
                staged.trade(instrument, desired, price)?;
            }
            Action::Lots {
                instrument,
                quote,
                targets,
                ranking,
            } => {
                let price = staged.price(self.evidence, quote, instrument, PriceKind::Execution)?;
                let order = self.plan.resolve_lots(
                    op,
                    instrument,
                    targets,
                    ranking.as_ref(),
                    self.evidence,
                    &staged.next.lots,
                )?;
                let (target, allocations) =
                    self.plan
                        .complete_lots(order.as_ref(), instrument, &mut staged.next.lots)?;
                let prior = self
                    .state
                    .positions
                    .get(instrument)
                    .map_or(0, |p| p.quantity);
                if order.as_ref().map_or(0, |o| o.quantity)
                    != Atom::from(target) - Atom::from(prior)
                {
                    return Err("lot and wallet quantity differ");
                }
                trade = prior.signum() != target.signum() && target != 0
                    || target.unsigned_abs() > prior.unsigned_abs();
                staged.trade(
                    instrument,
                    self.bound_quantity(op, instrument, quote, target)?,
                    price,
                )?;
                staged.allocations = allocations;
            }
            Action::Hedge {
                first,
                second,
                signal,
            } => {
                if let Some((a, b)) = self.evidence.hedge(op, signal, &mut staged.next.drift)? {
                    for (leg, direction) in [(first, a), (second, b)] {
                        let qty = leg.contracts.checked_mul(direction).ok_or(OVERFLOW)?;
                        let price = staged.price(
                            self.evidence,
                            &leg.quote,
                            &leg.instrument,
                            PriceKind::Execution,
                        )?;
                        staged.trade(
                            &leg.instrument,
                            self.bound_quantity(op, &leg.instrument, &leg.quote, qty)?,
                            price,
                        )?;
                    }
                    trade = true;
                }
            }
            Action::Mark { instrument, quote } => {
                let price = staged.price(self.evidence, quote, instrument, PriceKind::Mark)?;
                staged.apply(EventKind::Mark, |state| {
                    if let Some(p) = state.positions.get_mut(instrument) {
                        p.mark = price;
                    }
                    Ok(())
                })?;
            }
            Action::Settle {
                instrument,
                settlement,
            } => {
                let price =
                    staged.price(self.evidence, settlement, instrument, PriceKind::Settlement)?;
                staged.settle(instrument, price)?;
            }
            Action::Expire {
                instrument,
                settlement,
                delivery_invoice,
            } => {
                let price =
                    staged.price(self.evidence, settlement, instrument, PriceKind::Settlement)?;
                let underlying = &self.terms[instrument.as_str()].underlying;
                let invoice = delivery_invoice
                    .as_ref()
                    .map(|key| {
                        staged.price(self.evidence, key, underlying, PriceKind::DeliveryInvoice)
                    })
                    .transpose()?;
                staged.expire(instrument, price, invoice)?;
            }
            Action::Roll {
                from,
                to,
                close_quote,
                open_quote,
            } => {
                let quantity = staged
                    .next
                    .positions
                    .get(from)
                    .ok_or("roll source is flat")?
                    .quantity;
                if staged.next.positions.contains_key(to) {
                    return Err("roll destination is already held");
                }
                let exit = staged.price(self.evidence, close_quote, from, PriceKind::Execution)?;
                let entry = staged.price(self.evidence, open_quote, to, PriceKind::Execution)?;
                staged.trade(from, self.bound_quantity(op, from, close_quote, 0)?, exit)?;
                staged.trade(
                    to,
                    self.bound_quantity(op, to, open_quote, quantity)?,
                    entry,
                )?;
                trade = true;
            }
        }
        if trade {
            let equity = staged
                .next
                .cash
                .checked_add(staged.next.assets(&self.terms)?)
                .ok_or(OVERFLOW)?;
            if staged.next.positions.len() > self.plan.account.max_positions
                || (!self.plan.account.allow_short
                    && staged.next.positions.values().any(|p| p.quantity < 0))
                || staged
                    .next
                    .gross_exposure(&self.terms)?
                    .checked_mul(MARGIN_SCALE)
                    .ok_or(OVERFLOW)?
                    > equity
                        .checked_mul(Atom::from(self.plan.account.max_gross_bps))
                        .ok_or(OVERFLOW)?
            {
                return Err("futures position or gross exposure limit");
            }
            if equity
                < staged
                    .next
                    .margin(&self.terms, self.plan.account.initial_margin_bps)?
            {
                return Err("insufficient futures initial margin");
            }
        }
        Ok(staged)
    }

    fn apply(&mut self, op: &'a Operation, sink: &mut ExecutionJournal) -> Result<(), Error> {
        let command = serde_json::to_vec(op).map_err(|_| "futures operation encoding")?;
        if sink
            .lookup(&op.id, &command)
            .map_err(|_| "futures operation conflict")?
            .is_some()
        {
            return Ok(());
        }
        let staged = self.prepare_operation(op)?;
        let next = staged.next;
        let entries = staged.entries;
        let allocations = staged.allocations.iter().map(|row| json!({
            "wallet":row.id.wallet,"instrument":row.id.instrument,"strategy":row.id.strategy,
            "formation_period":row.id.formation_period,"lot_id":row.id.lot_id,"expired":row.expired,
            "internal_atoms":row.internal_atoms.to_string(),"external_atoms":row.external_atoms.to_string(),
            "fee_atoms":row.fee_atoms.to_string(),"closing_quantity_atoms":row.closing_quantity.to_string(),
        })).collect::<Vec<_>>();
        let assets = next.assets(&self.terms)?;
        let equity = next.cash.checked_add(assets).ok_or(OVERFLOW)?;
        let minimum = next.margin(&self.terms, self.plan.account.maintenance_margin_bps)?;
        let record = serde_json::to_vec(&json!({"cash_atoms":next.cash.to_string(),
            "unrealized_and_delivery_atoms":assets.to_string(), "nav_atoms":equity.to_string(),
            "maintenance_margin_atoms":minimum.to_string(), "margin_deficit":equity < minimum,
            "lot_allocations":allocations,
            "deliveries":next.delivery.iter().map(|(k,v)|(k,v.units.to_string())).collect::<BTreeMap<_,_>>(),
            "positions":next.positions.iter().map(|(k,v)| (k,v.quantity)).collect::<BTreeMap<_,_>>() }))
            .map_err(|_| "futures record encoding")?;
        let posted = encode_entries(&entries)?;
        let mut write = || sink.append_with_postings(&op.id, &command, &record, posted.as_deref());
        if entries.is_empty() {
            write().map_err(|_| "futures durable write rejected")?;
        } else {
            self.journal
                .commit_with(
                    &entries,
                    &BTreeMap::from([(
                        self.plan.account.wallet.clone(),
                        ClosingBalance {
                            cash: next.cash,
                            equity,
                        },
                    )]),
                    |_| write().map_err(|_| crate::unified_ledger::Error::DurableWriteRejected),
                )
                .map_err(|_| "futures journal conservation or durable write")?;
        }
        self.state = next;
        Ok(())
    }
}

fn encode_entries(entries: &[JournalEvent]) -> Result<Option<Vec<u8>>, Error> {
    if entries.is_empty() {
        return Ok(None);
    }
    let mut batch = Vec::new();
    for entry in entries {
        batch.push(
            serde_json::from_slice::<Value>(
                &entry
                    .storage_bytes()
                    .map_err(|_| "futures posting encoding")?,
            )
            .map_err(|_| "futures posting encoding")?,
        );
    }
    serde_json::to_vec(&batch)
        .map(Some)
        .map_err(|_| "futures posting batch encoding")
}

pub(crate) fn execute(
    bound: BoundPlan<'_>,
    context: &[u8],
    path: &Path,
    canceled: &dyn Fn() -> bool,
) -> Result<(JournalHead, Value), Error> {
    let mut book = FutureBook::new(bound)?;
    let mut sink = ExecutionJournal::create(path, context).map_err(|_| "futures journal create")?;
    for op in &bound.plan.operations {
        if canceled() {
            return Err("futures execution canceled");
        }
        book.apply(op, &mut sink)?;
    }
    sink.checkpoint_export()
        .map_err(|_| "futures journal export")?;
    let head = sink.head();
    verify_replay(bound, context, path, &head, canceled)?;
    let row = sink.row(head.count).map_err(|_| "futures terminal row")?;
    Ok((
        head,
        serde_json::from_slice(&row.record).map_err(|_| "futures terminal record")?,
    ))
}

fn verify_replay(
    bound: BoundPlan<'_>,
    context: &[u8],
    path: &Path,
    head: &JournalHead,
    canceled: &dyn Fn() -> bool,
) -> Result<(), Error> {
    let mut replay = FutureBook::new(bound)?;
    let plan = bound.plan;
    let mut independent =
        ExecutionJournal::create_temporary(context).map_err(|_| "futures replay create")?;
    let stored = ExecutionJournal::open_read_only(path, context, head)
        .map_err(|_| "futures journal validation")?;
    if head.count != plan.operations.len() as u64 {
        return Err("futures journal row count differs");
    }
    let mut previous = json!({"cash_atoms":plan.account.starting_cash_atoms.to_string(),
        "unrealized_and_delivery_atoms":"0","positions":{},"deliveries":{}});
    for (index, op) in plan.operations.iter().enumerate() {
        if canceled() {
            return Err("futures execution canceled");
        }
        replay.apply(op, &mut independent)?;
        let cursor = index as u64 + 1;
        let expected = independent.row(cursor).map_err(|_| "futures replay row")?;
        let actual = stored.row(cursor).map_err(|_| "futures stored row")?;
        let observation: Value =
            serde_json::from_slice(&actual.record).map_err(|_| "invalid futures record")?;
        let posted = stored
            .postings(&op.id)
            .map_err(|_| "futures durable posting read")?;
        let required = [
            "cash_atoms",
            "unrealized_and_delivery_atoms",
            "positions",
            "deliveries",
        ]
        .iter()
        .any(|key| observation[*key] != previous[*key])
            || matches!(op.action, Action::Roll { .. });
        if required && posted.is_none() {
            return Err("required futures posting missing");
        }
        if expected.key != actual.key
            || expected.command != actual.command
            || expected.record != actual.record
            || independent
                .postings(&op.id)
                .map_err(|_| "futures replay posting read")?
                != posted
        {
            return Err("futures replay divergence");
        }
        previous = observation;
    }
    Ok(())
}

pub(crate) fn requested(request: &crate::EngineRequestV2) -> bool {
    request
        .strategy
        .decision_plan
        .allocation
        .get("expiring_futures")
        .is_some()
}

pub(crate) fn request_plan(request: &crate::EngineRequestV2) -> Result<Option<FuturePlan>, Error> {
    use crate::engine_request::{AccountType, BalanceMode, PositionMode, RunScopeId};
    let allocation = &request.strategy.decision_plan.allocation;
    let Some(raw) = allocation.get("expiring_futures") else {
        return Ok(None);
    };
    let plan: FuturePlan = serde_json::from_value(raw.clone())
        .map_err(|_| "invalid expiring futures configuration")?;
    plan.prepare()?;
    let account = &request.simulation.account;
    let symbols = plan
        .contracts
        .iter()
        .map(|term| term.instrument.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    let declared = request
        .data_requirements
        .symbols
        .iter()
        .map(String::as_str)
        .collect::<std::collections::BTreeSet<_>>();
    let decision = &request.strategy.decision_plan;
    if plan.strategy_id != request.strategy.strategy_id
        || plan.account.currency != account.base_currency
        || account.account_type != AccountType::Margin
        || account.balance_mode != BalanceMode::Cash
        || account.position_mode != PositionMode::Netting
        || plan.account.starting_cash_atoms.unsigned_abs() > 9_007_199_254_740_991
        || account.starting_balance != plan.account.starting_cash_atoms as f64
        || account
            .starting_balance_atoms
            .as_deref()
            .and_then(|v| v.parse::<i64>().ok())
            != Some(plan.account.starting_cash_atoms)
        || account.leverage_limit != 10_000.0 / f64::from(plan.account.initial_margin_bps)
        || request.simulation.risk["allow_short"].as_bool() != Some(plan.account.allow_short)
        || request.simulation.risk["max_positions"].as_u64()
            != Some(plan.account.max_positions as u64)
        || request.simulation.risk["max_gross_exposure"].as_f64()
            != Some(f64::from(plan.account.max_gross_bps) / 10_000.0)
        || request.simulation.risk["long_short"]
            != if plan.account.allow_short {
                "long_short"
            } else {
                "long_only"
            }
        || request.simulation.venue.settlement_days != 0
        || request.simulation.fill_model["cost"]
            .as_object()
            .is_some_and(|cost| {
                ["transaction_cost", "slippage", "short_borrow_rate_annual"]
                    .iter()
                    .any(|key| cost.get(*key).is_some_and(|v| v.as_f64() != Some(0.0)))
            })
        || request.simulation.fill_model["liquidity"]["max_fill_fraction"]
            .as_f64()
            .is_some_and(|n| n != 1.0)
        || !decision.required_actions.is_empty()
        || request.simulation.fill_model["actions"]
            .as_array()
            .is_some_and(|a| !a.is_empty())
        || account.idle_cash_interest_policy.is_some()
        || account.dividend_settlement_policy.is_some()
        || request.simulation.cash_quantity_capability.is_some()
        || request.simulation.perpetual_execution_spec.is_some()
        || request.workflow.run_scope != RunScopeId::Single
        || request.workflow.workflow_id != crate::config::WorkflowId::SingleBacktest
        || allocation["method"] != "fixed_weights"
        || allocation.as_object().is_none_or(|map| map.len() != 2)
        || !decision
            .signals
            .as_object()
            .is_some_and(serde_json::Map::is_empty)
        || !decision.computed_fields.is_empty()
        || !request.data_requirements.external_features.is_empty()
        || symbols != declared
    {
        return Err("futures account, strategy, symbols, workflow or decision fields differ");
    }
    Ok(Some(plan))
}

/// Exact decimal integer clocks are hashed before entering the JCS descriptor.
pub(crate) fn exact_digest<T: Serialize>(value: &T) -> Result<String, Error> {
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(value).map_err(|_| "invalid futures identity encoding")?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

pub(crate) fn sealed_evidence<'a>(
    plan: &FuturePlan,
    manifest: &'a crate::market_data_kernel::MarketDataBundleV3,
) -> Result<&'a FutureEvidence, Error> {
    let evidence = manifest
        .expiring_futures_evidence
        .as_ref()
        .ok_or("missing sealed futures evidence")?;
    if manifest
        .calendars
        .values()
        .filter(|cal| cal.calendar_id == plan.calendar_id)
        .count()
        != 1
    {
        return Err("missing or ambiguous sealed futures calendar");
    }
    Ok(evidence)
}

pub(crate) fn replay_sealed<'a>(
    plan: &'a FuturePlan,
    manifest: &'a crate::market_data_kernel::MarketDataBundleV3,
    root: &str,
    canceled: &dyn Fn() -> bool,
) -> Result<BoundPlan<'a>, SealedReplayError> {
    use crate::market_data_kernel::{
        MarketDataBundleV3ReplayBatchConsumer, MarketDataBundleV3ReplayInput, TableSpec,
    };
    use arrow_array::{Array, RecordBatch, StringArray, TimestampNanosecondArray};

    struct Calendar<'a> {
        table: &'a str,
        id: &'a str,
        observed: BTreeMap<String, SessionWindow>,
        canceled: &'a dyn Fn() -> bool,
    }
    impl MarketDataBundleV3ReplayBatchConsumer for Calendar<'_> {
        fn checkpoint(&mut self) -> Result<(), String> {
            if (self.canceled)() {
                Err("futures replay canceled".into())
            } else {
                Ok(())
            }
        }

        fn consume_validated_batch(
            &mut self,
            table: &TableSpec,
            batch: &RecordBatch,
        ) -> Result<(), String> {
            self.checkpoint()?;
            if table.table_id != self.table {
                return Ok(());
            }
            let ids = batch
                .column_by_name("calendar_id")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .ok_or("futures sealed calendar id missing")?;
            let labels = batch
                .column_by_name("session_label")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .ok_or("futures sealed session label missing")?;
            let opens = batch
                .column_by_name("open_timestamp")
                .and_then(|c| c.as_any().downcast_ref::<TimestampNanosecondArray>())
                .ok_or("futures sealed session open missing")?;
            let closes = batch
                .column_by_name("close_timestamp")
                .and_then(|c| c.as_any().downcast_ref::<TimestampNanosecondArray>())
                .ok_or("futures sealed session close missing")?;
            for i in 0..batch.num_rows() {
                if ids.is_null(i)
                    || labels.is_null(i)
                    || opens.is_null(i)
                    || closes.is_null(i)
                    || opens.value(i) > closes.value(i)
                    || ids.value(i) != self.id
                    || self
                        .observed
                        .insert(
                            labels.value(i).to_owned(),
                            SessionWindow {
                                open_ns: opens.value(i),
                                close_ns: closes.value(i),
                            },
                        )
                        .is_some()
                {
                    return Err("invalid sealed futures session window".into());
                }
            }
            Ok(())
        }
    }

    let evidence = sealed_evidence(plan, manifest).map_err(SealedReplayError::Evidence)?;
    let calendar = manifest
        .calendars
        .values()
        .find(|cal| cal.calendar_id == plan.calendar_id)
        .ok_or(SealedReplayError::Evidence("no futures calendar"))?;
    let mut consumer = Calendar {
        table: &manifest
            .tables
            .session_windows
            .get(&calendar.session_window_table)
            .ok_or(SealedReplayError::Evidence(
                "sealed futures calendar table not found",
            ))?
            .table_id,
        id: &calendar.calendar_id,
        observed: BTreeMap::new(),
        canceled,
    };
    crate::market_data_kernel::replay_market_data_bundle_v3_with_consumer(
        MarketDataBundleV3ReplayInput {
            manifest: manifest.clone(),
            bundle_root: root.to_owned(),
            batch_rows: crate::market_data_kernel::MAX_BATCH_ROWS,
        },
        &mut consumer,
    )
    .map_err(SealedReplayError::Bundle)?;
    plan.bind(evidence, &consumer.observed)
        .map_err(SealedReplayError::Evidence)
}

#[cfg(test)]
#[path = "expiring_futures_tests.rs"]
mod tests;
