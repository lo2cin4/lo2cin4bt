//! Portfolio coordinator for isolated instances of the shared perpetual matcher.
use crate::cash_execution_matcher::{
    perpetual_journal::{Command, MemberCheckpoint, Outcome},
    DeterministicExecutionCost, EventKey, ExecutionMatcher, ExplicitOrderIntent, MatcherError,
    MatchingEvent, PriorCompletedCapacity, ReferenceQuote, TimeInForce,
};
use crate::cash_quantity::cash_event_sink::execution_journal::ExecutionJournal;
use crate::cash_quantity::{price_quantity_to_money, Atom, Side};
use crate::perpetual_account;
use crate::unified_ledger::{
    Book, ClosingBalance, EventKind, Journal, JournalEvent, OpeningBalance, Posting, Unit,
};
use crate::unified_target_intent::{
    validate_clock, DecisionClock, ExecutionAt, ExecutionPhase, IntentBinding, UnifiedTargetIntent,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

const OVERFLOW: &str = "portfolio atom arithmetic overflow";
const TRANSIT: &str = "clearing/in_transit";

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WalletKey {
    venue_id: String,
    wallet_id: String,
}
impl WalletKey {
    fn valid(&self) -> bool {
        let identifier = |s: &str| {
            !s.is_empty()
                && s.len() <= 80
                && s.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.'))
        };
        identifier(&self.venue_id) && identifier(&self.wallet_id) && self.scoped() != TRANSIT
    }
    fn scoped(&self) -> String {
        format!("{}/{}", self.venue_id, self.wallet_id)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WalletSpec {
    key: WalletKey,
    account: perpetual_account::Config,
    cost: DeterministicExecutionCost,
}
impl WalletSpec {
    fn matcher(&self) -> std::result::Result<ExecutionMatcher, MatcherError> {
        let mut account = self.account.clone();
        account.identity.account_id = self.key.scoped();
        ExecutionMatcher::new_perpetual(account, self.cost.clone())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Leg {
    wallet: WalletKey,
    target_quantity: Atom,
    quote: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Action {
    Mark {
        wallet: WalletKey,
        quote: String,
    },
    Funding {
        wallet: WalletKey,
        quote: String,
        settlement_id: String,
        numerator: i64,
        rate_scale: u32,
    },
    Target {
        legs: Vec<Leg>,
    },
    Liquidate {
        wallet: WalletKey,
        quote: String,
    },
    TransferInitiated {
        from: WalletKey,
        to: WalletKey,
        amount: Atom,
        fee: Atom,
        settle_at_ns: i64,
    },
    TransferSettled {
        transfer_id: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Operation {
    id: String,
    time_ns: i64,
    sequence: u64,
    action: Action,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Plan {
    wallets: Vec<WalletSpec>,
    operations: Vec<Operation>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Quote {
    wallet: WalletKey,
    instrument: String,
    source_ns: i64,
    available_ns: i64,
    raw_price: Atom,
    capacity: Option<Atom>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Evidence {
    quotes: BTreeMap<String, Quote>,
    funding: BTreeMap<String, FundingInput>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct FundingInput {
    wallet: WalletKey,
    settlement_id: String,
    time_ns: i64,
    source_ns: i64,
    available_ns: i64,
    numerator: i64,
    rate_scale: u32,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("{0}")]
    Invalid(&'static str),
    #[error("perpetual member failed: {0:?}")]
    Matcher(MatcherError),
    #[error("portfolio journal failed: {0:?}")]
    Storage(crate::cash_quantity::cash_event_sink::SinkError),
}
impl From<MatcherError> for Error {
    fn from(e: MatcherError) -> Self {
        Self::Matcher(e)
    }
}
impl From<crate::cash_quantity::cash_event_sink::SinkError> for Error {
    fn from(e: crate::cash_quantity::cash_event_sink::SinkError) -> Self {
        Self::Storage(e)
    }
}
type Result<T> = std::result::Result<T, Error>;
fn require(yes: bool, reason: &'static str) -> Result<()> {
    if yes {
        Ok(())
    } else {
        Err(Error::Invalid(reason))
    }
}

impl Plan {
    pub(crate) fn prepare(&self) -> Result<()> {
        require(
            !self.wallets.is_empty()
                && self.wallets.len() <= 32
                && !self.operations.is_empty()
                && self.operations.len() <= 50_000,
            "invalid portfolio shape",
        )?;
        let first = &self.wallets[0].account;
        let mut accounts = BTreeMap::new();
        for w in &self.wallets {
            let a = &w.account;
            require(
                w.key.valid()
                    && a.identity.account_id == w.key.wallet_id
                    && a.identity.base_currency == first.identity.base_currency
                    && a.scales.money_scale == first.scales.money_scale
                    && a.scales.money_increment == first.scales.money_increment
                    && accounts.insert(&w.key, w).is_none(),
                "invalid or duplicate wallet or money grid",
            )?;
            w.matcher()?;
        }
        let mut ids = BTreeSet::new();
        let mut settlements = BTreeSet::new();
        let mut transfers = BTreeMap::new();
        let mut last = None;
        let term = |key: &WalletKey| {
            accounts
                .get(key)
                .copied()
                .ok_or(Error::Invalid("missing venue-wallet terms"))
        };
        for op in &self.operations {
            let key = (op.time_ns, op.sequence);
            require(
                op.time_ns > 0
                    && op.id.len() <= 150
                    && !op.id.is_empty()
                    && !op.id.chars().any(char::is_control)
                    && ids.insert(&op.id)
                    && last.is_none_or(|before| before < key),
                "invalid global operation order or duplicate id",
            )?;
            last = Some(key);
            match &op.action {
                Action::Mark { wallet, quote } | Action::Liquidate { wallet, quote } => {
                    term(wallet)?;
                    require(!quote.is_empty(), "missing mark or liquidation quote id")?;
                }
                Action::Funding {
                    wallet,
                    quote,
                    settlement_id,
                    rate_scale,
                    ..
                } => {
                    term(wallet)?;
                    require(
                        !quote.is_empty()
                            && !settlement_id.is_empty()
                            && *rate_scale <= 18
                            && settlements.insert((wallet, settlement_id)),
                        "invalid or duplicate wallet funding settlement",
                    )?;
                }
                Action::Target { legs } => {
                    require(
                        !legs.is_empty() && legs.len() <= accounts.len(),
                        "empty or oversized target group",
                    )?;
                    let mut distinct = BTreeSet::new();
                    for leg in legs {
                        let w = term(&leg.wallet)?;
                        require(
                            distinct.insert(&leg.wallet)
                                && leg.target_quantity % w.account.scales.quantity_increment == 0,
                            "duplicate wallet target or invalid contract lot",
                        )?;
                    }
                }
                Action::TransferInitiated {
                    from,
                    to,
                    amount,
                    fee,
                    settle_at_ns,
                } => {
                    let w = term(from)?;
                    term(to)?;
                    let grid = w.account.scales.money_increment;
                    require(
                        from != to
                            && *amount > 0
                            && *fee >= 0
                            && amount.checked_add(*fee).is_some()
                            && amount % grid == 0
                            && fee % grid == 0
                            && *settle_at_ns > op.time_ns,
                        "invalid in-transit transfer amount or settlement clock",
                    )?;
                    transfers.insert(&op.id, *settle_at_ns);
                }
                Action::TransferSettled { transfer_id } => {
                    require(
                        transfers.remove(transfer_id) == Some(op.time_ns),
                        "transfer does not settle at its declared clock",
                    )?;
                }
            }
        }
        require(
            transfers.is_empty(),
            "missing scheduled transfer settlement",
        )
    }

    fn bind(&self, evidence: &Evidence) -> Result<()> {
        self.prepare()?;
        require(
            evidence.quotes.len() <= 100_000 && evidence.funding.len() <= 50_000,
            "excessive sealed wallet source rows",
        )?;
        let accounts = self
            .wallets
            .iter()
            .map(|w| (&w.key, w))
            .collect::<BTreeMap<_, _>>();
        for op in &self.operations {
            match &op.action {
                Action::Mark { wallet, quote } => {
                    evidence.quote(accounts[wallet], quote, op.time_ns)?;
                }
                Action::Liquidate { wallet, quote } => {
                    require(
                        evidence
                            .quote(accounts[wallet], quote, op.time_ns)?
                            .capacity
                            .is_some(),
                        "sealed liquidation capacity is missing",
                    )?;
                }
                Action::Funding {
                    wallet,
                    quote,
                    settlement_id,
                    numerator,
                    rate_scale,
                } => {
                    evidence.quote(accounts[wallet], quote, op.time_ns)?;
                    let row = evidence
                        .funding
                        .get(&op.id)
                        .ok_or(Error::Invalid("missing wallet funding evidence"))?;
                    require(
                        row.wallet == *wallet
                            && row.settlement_id == *settlement_id
                            && row.time_ns == op.time_ns
                            && row.numerator == *numerator
                            && row.rate_scale == *rate_scale,
                        "wallet funding identity, clock or rate differs from sealed source",
                    )?;
                    validate_clock(
                        row.source_ns,
                        row.available_ns,
                        ExecutionAt::Instant(op.time_ns),
                        false,
                    )
                    .map_err(Error::Invalid)?;
                }
                Action::Target { legs } => {
                    for leg in legs {
                        if let Some(id) = &leg.quote {
                            let q = evidence.quote(accounts[&leg.wallet], id, op.time_ns)?;
                            require(
                                q.capacity.is_some(),
                                "sealed activation capacity is missing",
                            )?;
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

impl Evidence {
    fn quote(&self, terms: &WalletSpec, id: &str, cutoff: i64) -> Result<&Quote> {
        let row = self
            .quotes
            .get(id)
            .ok_or(Error::Invalid("missing sealed wallet quote"))?;
        let grid = &terms.account.scales;
        require(
            row.wallet == terms.key
                && row.instrument == terms.account.identity.instrument
                && row.raw_price > 0
                && row.raw_price % grid.price_increment == 0
                && row
                    .capacity
                    .is_none_or(|q| q >= 0 && q % grid.quantity_increment == 0),
            "sealed quote wallet, instrument or increments differ",
        )?;
        validate_clock(
            row.source_ns,
            row.available_ns,
            ExecutionAt::Instant(cutoff),
            false,
        )
        .map_err(Error::Invalid)?;
        require(
            cutoff
                .checked_sub(row.available_ns)
                .is_some_and(|n| n <= terms.account.max_mark_age_ns),
            "sealed wallet quote is stale",
        )?;
        Ok(row)
    }
}

#[derive(Clone)]
struct Transit {
    to: WalletKey,
    amount: Atom,
    settle_at_ns: i64,
}

pub(crate) type WalletBook = BTreeMap<WalletKey, ExecutionMatcher>;

pub(crate) fn singleton_wallet(venue: &str, matcher: ExecutionMatcher) -> WalletBook {
    let wallet_id = matcher.intent_identity().account_id.clone();
    BTreeMap::from([(
        WalletKey {
            venue_id: venue.to_owned(),
            wallet_id,
        },
        matcher,
    )])
}

struct Portfolio<'a> {
    wallets: WalletBook,
    specs: BTreeMap<WalletKey, &'a WalletSpec>,
    evidence: &'a Evidence,
    transit: BTreeMap<String, Transit>,
}

struct Capture {
    members: Vec<Value>,
    postings: Option<Vec<u8>>,
}
struct ClearingLeg {
    wallet: String,
    opening: ClosingBalance,
    after: ClosingBalance,
    atoms: i128,
}
fn transfer_postings(
    op: &Operation,
    currency: &str,
    kind: EventKind,
    members: [ClearingLeg; 2],
    fee: Atom,
) -> Result<Vec<u8>> {
    let mut opens = BTreeMap::new();
    let mut closes = BTreeMap::new();
    let mut postings = Vec::new();
    for member in members {
        let ClearingLeg {
            wallet,
            opening,
            after,
            atoms,
        } = member;
        let assets = opening
            .equity
            .checked_sub(opening.cash)
            .ok_or(Error::Invalid(OVERFLOW))?;
        opens.insert(
            wallet.clone(),
            OpeningBalance {
                currency: currency.to_owned(),
                cash: opening.cash,
                marked_assets: assets,
            },
        );
        closes.insert(wallet.clone(), after);
        let frozen = wallet == TRANSIT;
        let pair = |book, atoms| Posting {
            wallet: wallet.clone(),
            unit: Unit::Money(currency.to_owned()),
            book,
            atoms,
        };
        let cost = if atoms < 0 && kind == EventKind::TransferInitiated && !frozen {
            i128::from(fee)
        } else {
            0
        };
        postings.push(pair(
            if frozen { Book::InTransit } else { Book::Cash },
            atoms,
        ));
        postings.push(pair(Book::ExternalFlow, -atoms - cost));
        if cost != 0 {
            postings.push(pair(Book::Pnl, cost));
        }
    }
    let entry = JournalEvent {
        id: op.id.clone(),
        timestamp_ns: op.time_ns,
        sequence: op.sequence,
        kind,
        postings,
    };
    Journal::new(opens, 1)
        .and_then(|mut journal| journal.commit(std::slice::from_ref(&entry), &closes))
        .map_err(|_| Error::Invalid("unbalanced wallet and transit postings"))?;
    entry
        .storage_bytes()
        .map_err(|_| Error::Invalid("transfer posting encoding"))
}

impl<'a> Portfolio<'a> {
    fn new(plan: &'a Plan, evidence: &'a Evidence) -> Result<Self> {
        plan.bind(evidence)?;
        Ok(Self {
            wallets: plan
                .wallets
                .iter()
                .map(|w| Ok((w.key.clone(), w.matcher()?)))
                .collect::<Result<_>>()?,
            specs: plan.wallets.iter().map(|w| (w.key.clone(), w)).collect(),
            evidence,
            transit: BTreeMap::new(),
        })
    }

    fn transit_cash(&self) -> Result<i128> {
        self.transit.values().try_fold(0_i128, |sum, row| {
            sum.checked_add(i128::from(row.amount))
                .ok_or(Error::Invalid(OVERFLOW))
        })
    }

    fn projection(&self) -> Result<Value> {
        let mut nav = self.transit_cash()?;
        let mut gross = 0_i128;
        let mut funding = 0_i128;
        let mut rows = Vec::with_capacity(self.wallets.len());
        for (key, m) in &self.wallets {
            let state = m.perpetual_snapshot()?;
            let a = &state.account;
            nav = nav
                .checked_add(i128::from(a.equity))
                .ok_or(Error::Invalid(OVERFLOW))?;
            funding = funding
                .checked_add(i128::from(a.funding_net))
                .ok_or(Error::Invalid(OVERFLOW))?;
            if a.quantity != 0 {
                let mark = a
                    .mark
                    .ok_or(Error::Invalid("mark is required to project exposure"))?;
                let notional = price_quantity_to_money(
                    mark,
                    a.quantity.checked_abs().ok_or(Error::Invalid(OVERFLOW))?,
                    &self.specs[key].account.scales,
                )
                .map_err(|_| Error::Invalid("exposure projection cannot be quantified"))?;
                gross = gross
                    .checked_add(i128::from(notional))
                    .ok_or(Error::Invalid(OVERFLOW))?;
            }
            rows.push(json!({"wallet":key,"snapshot":state}));
        }
        Ok(
            json!({"nav_atoms":nav.to_string(),"gross_exposure_atoms":gross.to_string(),
            "funding_net_atoms":funding.to_string(),"in_transit_atoms":self.transit_cash()?.to_string(),"wallets":rows}),
        )
    }

    fn target(&mut self, op: &Operation, leg: &Leg) -> Result<Value> {
        let terms = self.specs[&leg.wallet];
        let Some(id) = &leg.quote else {
            return Ok(json!({"wallet":leg.wallet,"leg_status":"missing_quote"}));
        };
        let q = self.evidence.quote(terms, id, op.time_ns)?;
        let m = self
            .wallets
            .get_mut(&leg.wallet)
            .ok_or(Error::Invalid("wallet is absent"))?;
        let identity = m.intent_identity().clone();
        let binding = IntentBinding::new(
            &identity,
            &terms.account.scales,
            DecisionClock::Observed {
                source_ns: q.source_ns,
                available_ns: q.available_ns,
            },
            ExecutionAt::Open(op.time_ns),
            false,
        );
        let desired = UnifiedTargetIntent {
            phase: ExecutionPhase::Open,
            schedule: (),
            weights: leg.target_quantity,
        }
        .compile_quantity(&binding)
        .map_err(Error::Invalid)?;
        let before = m.perpetual_snapshot()?;
        let delta = desired
            .checked_sub(before.account.quantity)
            .ok_or(Error::Invalid(OVERFLOW))?;
        if delta == 0 {
            return Ok(json!({"wallet":leg.wallet,"leg_status":"unchanged"}));
        }
        let quantity = delta.checked_abs().ok_or(Error::Invalid(OVERFLOW))?;
        let submitted = EventKey {
            effective_time: q.available_ns,
            sequence: 0,
        };
        let eligible = EventKey {
            effective_time: op.time_ns,
            sequence: 0,
        };
        let activation = EventKey {
            effective_time: op.time_ns,
            sequence: 1,
        };
        let quote_key = EventKey {
            effective_time: q.available_ns,
            sequence: 0,
        };
        let intent = ExplicitOrderIntent {
            event_id: op.id.clone(),
            order_id: op.id.clone(),
            side: if delta > 0 { Side::Buy } else { Side::Sell },
            quantity,
            submitted_at: submitted,
            activation: eligible,
            reference: ReferenceQuote {
                price: q.raw_price,
                available_at: quote_key.clone(),
                identity: identity.clone(),
            },
            cash_budget_limit_atoms: None,
            order_metadata: None,
            time_in_force: TimeInForce::IocMarket,
        };
        let reduce_only = desired.signum() == before.account.quantity.signum() || desired == 0;
        let reduce_only =
            reduce_only && desired.unsigned_abs() < before.account.quantity.unsigned_abs();
        let admit = Command::Admit {
            intent,
            reduce_only,
        };
        let accepted = match m.apply_perpetual_member(admit) {
            Ok((_, row)) => row,
            Err(
                MatcherError::InsufficientAvailableMargin
                | MatcherError::Perpetual(
                    perpetual_account::Error::InsufficientMargin
                    | perpetual_account::Error::MissingMark
                    | perpetual_account::Error::StaleMark,
                ),
            ) => {
                return Ok(
                    json!({"wallet":leg.wallet,"leg_status":"rejected_margin_or_mark","snapshot":m.perpetual_snapshot()?}),
                );
            }
            Err(e) => return Err(e.into()),
        };
        let event = MatchingEvent {
            event_id: op.id.clone(),
            key: activation,
            raw_price: q.raw_price,
            identity: identity.clone(),
            capacity: Some(PriorCompletedCapacity {
                quantity: q.capacity.ok_or(Error::Invalid("missing quote capacity"))?,
                completed_at: quote_key,
                source_id: id.clone(),
                identity,
            }),
        };
        let (result, fill) = m.apply_perpetual_member(Command::Activate {
            event,
            bar_open_proxy: false,
            execution_phase: None,
        })?;
        let Outcome::Activation(receipt) = result else {
            return Err(Error::Invalid("unexpected member activation result"));
        };
        let filled = receipt.fills.iter().try_fold(0_i64, |sum, row| {
            sum.checked_add(row.quantity)
                .ok_or(Error::Invalid(OVERFLOW))
        })?;
        let status = if filled == quantity {
            "filled"
        } else if filled > 0 {
            "partial_ioc"
        } else {
            "ioc_unfilled"
        };
        Ok(
            json!({"wallet":leg.wallet,"leg_status":status,"filled_atoms":filled,
            "member_commands":[accepted,fill]}),
        )
    }

    fn apply(&mut self, op: &Operation) -> Result<Capture> {
        let key = EventKey {
            effective_time: op.time_ns,
            sequence: op.sequence,
        };
        let mut postings = None;
        let members = match &op.action {
            Action::Mark { wallet, quote } => {
                let row = self.evidence.quote(self.specs[wallet], quote, op.time_ns)?;
                let (_, capture) = self
                    .wallets
                    .get_mut(wallet)
                    .unwrap()
                    .apply_perpetual_member(Command::Mark {
                        id: op.id.clone(),
                        key,
                        price: Some(row.raw_price),
                    })?;
                vec![json!({"wallet":wallet,"member":capture})]
            }
            Action::Funding {
                wallet,
                quote,
                settlement_id,
                numerator,
                rate_scale,
            } => {
                let row = self.evidence.quote(self.specs[wallet], quote, op.time_ns)?;
                let (_, capture) = self
                    .wallets
                    .get_mut(wallet)
                    .unwrap()
                    .apply_perpetual_member(Command::Funding {
                        id: op.id.clone(),
                        key,
                        settlement: settlement_id.clone(),
                        numerator: *numerator,
                        scale: *rate_scale,
                        mark: row.raw_price,
                        source_provenance: None,
                    })?;
                vec![json!({"wallet":wallet,"member":capture})]
            }
            Action::Target { legs } => legs
                .iter()
                .map(|leg| self.target(op, leg))
                .collect::<Result<_>>()?,
            Action::Liquidate { wallet, quote } => {
                let before = self.wallets[wallet].perpetual_snapshot()?;
                require(
                    before.account.liquidation_required,
                    "liquidation requires a wallet maintenance breach",
                )?;
                let leg = Leg {
                    wallet: wallet.clone(),
                    target_quantity: 0,
                    quote: Some(quote.clone()),
                };
                let order = self.target(op, &leg)?;
                vec![json!({"wallet":wallet,"liquidation_ioc":order})]
            }
            Action::TransferInitiated {
                from,
                to,
                amount,
                fee,
                settle_at_ns,
            } => {
                let debit = amount
                    .checked_add(*fee)
                    .and_then(Atom::checked_neg)
                    .ok_or(Error::Invalid(OVERFLOW))?;
                let (ledger, member) = self.clear(
                    op,
                    from,
                    debit,
                    i128::from(*amount),
                    *fee,
                    EventKind::TransferInitiated,
                )?;
                self.transit.insert(
                    op.id.clone(),
                    Transit {
                        to: to.clone(),
                        amount: *amount,
                        settle_at_ns: *settle_at_ns,
                    },
                );
                postings = Some(ledger);
                vec![
                    member,
                    json!({"wallet":TRANSIT,"transfer_id":op.id,"delta_atoms":amount.to_string()}),
                ]
            }
            Action::TransferSettled { transfer_id } => {
                let row = self
                    .transit
                    .get(transfer_id)
                    .ok_or(Error::Invalid("transfer is not in transit"))?
                    .clone();
                require(
                    row.settle_at_ns == op.time_ns,
                    "transfer settlement clock differs",
                )?;
                let (ledger, member) = self.clear(
                    op,
                    &row.to,
                    row.amount,
                    -i128::from(row.amount),
                    0,
                    EventKind::TransferSettled,
                )?;
                self.transit.remove(transfer_id);
                postings = Some(ledger);
                vec![
                    json!({"wallet":TRANSIT,"transfer_id":transfer_id,"delta_atoms":(-i128::from(row.amount)).to_string()}),
                    member,
                ]
            }
        };
        Ok(Capture { members, postings })
    }

    fn clear(
        &mut self,
        op: &Operation,
        wallet: &WalletKey,
        delta: Atom,
        transit_delta: i128,
        fee: Atom,
        kind: EventKind,
    ) -> Result<(Vec<u8>, Value)> {
        let transit = self.transit_cash()?;
        let next_transit = transit
            .checked_add(transit_delta)
            .ok_or(Error::Invalid(OVERFLOW))?;
        require(next_transit >= 0, "clearing ledger would go negative")?;
        let m = self.wallets.get_mut(wallet).unwrap();
        let before = m.perpetual_snapshot()?;
        m.apply_perpetual_clearing_delta(delta)?;
        let after = m.perpetual_snapshot()?;
        let balance =
            |m: &crate::cash_execution_matcher::PerpetualMatcherSnapshot| ClosingBalance {
                cash: i128::from(m.account.wallet),
                equity: i128::from(m.account.equity),
            };
        let clearing = |atoms| ClosingBalance {
            cash: atoms,
            equity: atoms,
        };
        let legs = [
            ClearingLeg {
                wallet: wallet.scoped(),
                opening: balance(&before),
                after: balance(&after),
                atoms: i128::from(delta),
            },
            ClearingLeg {
                wallet: TRANSIT.into(),
                opening: clearing(transit),
                after: clearing(next_transit),
                atoms: transit_delta,
            },
        ];
        let ledger = transfer_postings(
            op,
            &self.specs[wallet].account.identity.base_currency,
            kind,
            legs,
            fee,
        )?;
        Ok((
            ledger,
            json!({"wallet":wallet,"before":before,"after":after,"cash_delta_atoms":delta.to_string()}),
        ))
    }

    fn commit(&mut self, op: &Operation, sink: &mut ExecutionJournal) -> Result<Value> {
        let command = serde_json::to_vec(op).map_err(|_| Error::Invalid("operation encoding"))?;
        if let Some(row) = sink.lookup(&op.id, &command)? {
            return serde_json::from_slice(&row)
                .map_err(|_| Error::Invalid("stored portfolio receipt encoding"));
        }
        let keys: Vec<(&WalletKey, bool)> = match &op.action {
            Action::Mark { wallet, .. } | Action::Funding { wallet, .. } => vec![(wallet, false)],
            Action::Target { legs } => legs.iter().map(|leg| (&leg.wallet, true)).collect(),
            Action::Liquidate { wallet, .. } => vec![(wallet, true)],
            Action::TransferInitiated { from, .. } => vec![(from, false)],
            Action::TransferSettled { transfer_id } => vec![(
                &self
                    .transit
                    .get(transfer_id)
                    .ok_or(Error::Invalid("unknown pending transfer"))?
                    .to,
                false,
            )],
        };
        let checkpoints = keys
            .into_iter()
            .map(|(key, with_order)| {
                Ok((
                    key.clone(),
                    self.wallets[key].checkpoint_perpetual_member(
                        with_order.then_some(op.id.as_str()),
                        with_order.then_some(op.id.as_str()),
                    )?,
                ))
            })
            .collect::<Result<Vec<(WalletKey, MemberCheckpoint)>>>()?;
        let changed_transit = match &op.action {
            Action::TransferInitiated { .. } => {
                Some((op.id.clone(), self.transit.get(&op.id).cloned()))
            }
            Action::TransferSettled { transfer_id } => {
                Some((transfer_id.clone(), self.transit.get(transfer_id).cloned()))
            }
            _ => None,
        };
        let result = (|| {
            let capture = self.apply(op)?;
            let members = capture
                .members
                .iter()
                .map(|row| {
                    serde_json::to_vec(row).map_err(|_| Error::Invalid("member receipt encoding"))
                })
                .collect::<Result<Vec<_>>>()?;
            let record = json!({"portfolio":self.projection()?,"members_sha256":exact_digest(&members)?,
                "transfer_postings_sha256":exact_digest(&capture.postings)?});
            let payload = serde_json::to_vec(&record)
                .map_err(|_| Error::Invalid("portfolio receipt encoding"))?;
            sink.append_group(
                &op.id,
                &command,
                &payload,
                capture.postings.as_deref(),
                &members,
            )?;
            Ok(record)
        })();
        if result.is_err() {
            for (key, before) in checkpoints {
                self.wallets
                    .get_mut(&key)
                    .unwrap()
                    .restore_perpetual_member(before);
            }
            if let Some((id, row)) = changed_transit {
                if let Some(row) = row {
                    self.transit.insert(id, row);
                } else {
                    self.transit.remove(&id);
                }
            }
        }
        result
    }
}

pub(crate) fn exact_digest<T: Serialize>(input: &T) -> Result<String> {
    use sha2::{Digest, Sha256};
    let bytes =
        serde_json::to_vec(input).map_err(|_| Error::Invalid("portfolio identity encoding"))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn verify(
    plan: &Plan,
    evidence: &Evidence,
    context: &[u8],
    path: &Path,
    head: &crate::cash_execution_matcher::JournalHead,
    canceled: &dyn Fn() -> bool,
) -> Result<()> {
    let stored = ExecutionJournal::open_read_only(path, context, head)?;
    stored.verify_member_ownership()?;
    require(
        head.count == plan.operations.len() as u64,
        "portfolio operation count mismatch",
    )?;
    let mut replay = Portfolio::new(plan, evidence)?;
    let mut clean = ExecutionJournal::create_temporary(context)?;
    for (index, op) in plan.operations.iter().enumerate() {
        require(!canceled(), "portfolio replay canceled")?;
        replay.commit(op, &mut clean)?;
        let cursor = index as u64 + 1;
        let expected = clean.row(cursor)?;
        let actual = stored.row(cursor)?;
        require(
            expected.key == actual.key
                && expected.command == actual.command
                && expected.record == actual.record
                && clean.group_members(&op.id)? == stored.group_members(&op.id)?
                && clean.postings(&op.id)? == stored.postings(&op.id)?,
            "portfolio operation, posting or member replay mismatch",
        )?;
    }
    Ok(())
}

pub(crate) fn execute(
    plan: &Plan,
    evidence: &Evidence,
    context: &[u8],
    path: &Path,
    canceled: &dyn Fn() -> bool,
) -> Result<Value> {
    let mut state = Portfolio::new(plan, evidence)?;
    let mut sink = ExecutionJournal::create(path, context)?;
    for op in &plan.operations {
        require(!canceled(), "portfolio execution canceled")?;
        state.commit(op, &mut sink)?;
    }
    sink.checkpoint_export()?;
    let head = sink.head();
    verify(plan, evidence, context, path, &head, canceled)?;
    Ok(
        json!({"terminal":state.projection()?,"journal_head":head,"result_validation":{"status":"valid",
        "checks":["wallet_member_atomic_replay","transfer_clearing_conservation","isolated_margin"]}}),
    )
}

pub(crate) fn requested(request: &crate::EngineRequestV2) -> bool {
    request
        .strategy
        .decision_plan
        .allocation
        .get("multivenue_perpetual")
        .is_some()
}

pub(crate) fn request_plan(request: &crate::EngineRequestV2) -> Result<Option<Plan>> {
    use crate::engine_request::{AccountType, BalanceMode, PositionMode, RunScopeId};
    let decision = &request.strategy.decision_plan;
    let Some(raw) = decision.allocation.get("multivenue_perpetual") else {
        return Ok(None);
    };
    let plan: Plan = serde_json::from_value(raw.clone())
        .map_err(|_| Error::Invalid("invalid venue-wallet terms or operation structure"))?;
    plan.prepare()?;
    let account = &request.simulation.account;
    let first = &plan.wallets[0].account;
    let total = plan.wallets.iter().try_fold(0_i128, |a, w| {
        a.checked_add(i128::from(w.account.initial_wallet))
            .ok_or(Error::Invalid(OVERFLOW))
    })?;
    let exact = account
        .starting_balance_atoms
        .as_deref()
        .and_then(|s| s.parse::<i128>().ok());
    let symbols = plan
        .wallets
        .iter()
        .map(|w| w.account.identity.instrument.as_str())
        .collect::<BTreeSet<_>>();
    let data_symbols = request
        .data_requirements
        .symbols
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    let short = request.simulation.risk["allow_short"] == true;
    require(
        !crate::expiring_futures::requested(request)
            && request.simulation.perpetual_execution_spec.is_none()
            && request.simulation.cash_quantity_capability.is_none()
            && request.simulation.instrument_terms.is_none()
            && request.simulation.venue.settlement_days == 0
            && account.account_type == AccountType::Margin
            && account.balance_mode == BalanceMode::Cash
            && account.position_mode == PositionMode::Netting
            && account.base_currency == first.identity.base_currency
            && exact == Some(total)
            && total <= 9_007_199_254_740_991
            && account.starting_balance
                == total as f64 / 10_f64.powi(first.scales.money_scale as i32)
            && account.idle_cash_interest_policy.is_none()
            && account.dividend_settlement_policy.is_none()
            && request.workflow.run_scope == RunScopeId::Single
            && request.workflow.workflow_id == crate::config::WorkflowId::SingleBacktest
            && decision.allocation["method"] == "fixed_weights"
            && decision
                .allocation
                .as_object()
                .is_some_and(|m| m.len() == 2)
            && decision
                .signals
                .as_object()
                .is_some_and(serde_json::Map::is_empty)
            && decision.computed_fields.is_empty()
            && decision.required_actions.is_empty()
            && request.data_requirements.external_features.is_empty()
            && symbols == data_symbols
            && plan.wallets.iter().all(|w| {
                w.account.identity.strategy_id == request.strategy.strategy_id
                    && account.leverage_limit >= 10_000.0 / f64::from(w.account.initial_margin_bps)
            })
            && (short
                || plan.operations.iter().all(|op| match &op.action {
                    Action::Target { legs } => legs.iter().all(|leg| leg.target_quantity >= 0),
                    _ => true,
                })),
        "portfolio route, strategy, risk policy or opening balance differs",
    )?;
    Ok(Some(plan))
}

pub(crate) fn evidence<'a>(
    plan: &Plan,
    manifest: &'a crate::market_data_kernel::MarketDataBundleV3,
) -> Result<&'a Evidence> {
    let evidence = manifest
        .multivenue_perpetual_evidence
        .as_ref()
        .ok_or(Error::Invalid(
            "missing sealed multivenue perpetual evidence",
        ))?;
    plan.bind(evidence)?;
    Ok(evidence)
}

#[cfg(test)]
#[path = "perpetual_portfolio_tests.rs"]
mod tests;
