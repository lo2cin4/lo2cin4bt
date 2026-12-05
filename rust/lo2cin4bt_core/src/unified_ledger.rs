//! Exact double-entry journal candidate. Product reducers supply monetary values.
use std::collections::{BTreeMap, BTreeSet};

pub type EventId = String;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Unit {
    Money(String),
    Quantity(String),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Book {
    Cash,
    InTransit,
    /// Fair-value balance, or the adjustment above carrying basis in cash accounts.
    MarkedAssets,
    CostBasis,
    Receivable,
    RealizedPnl,
    ExecutionFee,
    InterestIncome,
    BorrowExpense,
    Position,
    Pnl,
    ExternalFlow,
    Counterparty,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Posting {
    pub wallet: String,
    pub unit: Unit,
    pub book: Book,
    pub atoms: i128,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventKind {
    Fill,
    Fee,
    Dividend,
    Interest,
    BorrowFee,
    Funding,
    VariationMargin,
    Expiry,
    Assignment,
    Transfer,
    TransferInitiated,
    TransferSettled,
    Liquidation,
    Mark,
    /// First usable valuation. A zero revaluation still records the transition.
    ValuationReady,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JournalEvent {
    pub id: EventId,
    pub timestamp_ns: i64,
    pub sequence: u64,
    pub kind: EventKind,
    pub postings: Vec<Posting>,
}

impl JournalEvent {
    /// Lossless auxiliary journal row. Atoms and clocks use decimal strings
    /// so consumers never round an i128 through a JSON double.
    pub(crate) fn storage_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        let legs: Vec<_> = self.postings.iter().map(|leg| {
            let (unit_kind, unit) = match &leg.unit {
                Unit::Money(name) => ("money", name),
                Unit::Quantity(name) => ("quantity", name),
            };
            serde_json::json!({
                "wallet": leg.wallet, "unit_kind": unit_kind, "unit": unit,
                "book": format!("{:?}", leg.book), "atoms": leg.atoms.to_string(),
            })
        }).collect();
        serde_json::to_vec(&serde_json::json!({
            "schema": "double_entry_posting_batch.v1", "event_id": self.id,
            "timestamp_ns": self.timestamp_ns.to_string(), "sequence": self.sequence.to_string(),
            "kind": format!("{:?}", self.kind), "postings": legs,
        }))
    }
}

pub struct OpeningBalance {
    pub currency: String,
    pub cash: i128,
    /// Total ledger carrying assets at opening, even when fair value is pending.
    pub marked_assets: i128,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClosingBalance {
    pub cash: i128,
    pub equity: i128,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    InvalidBatch,
    InvalidPosting,
    UnknownWallet,
    Replay,
    EventOrder,
    UnbalancedUnit,
    Overflow,
    CashBridge,
    EquityBridge,
    DurableWriteRejected,
}

struct Wallet {
    currency: String,
    balance: ClosingBalance,
}

#[derive(Default)]
struct Change {
    cash: i128,
    marked_assets: i128,
    income: i128,
}

pub struct Journal {
    wallets: BTreeMap<String, Wallet>,
    ids: BTreeSet<EventId>,
    last: Option<(i64, u64)>,
    event_limit: usize,
}

fn add(lhs: i128, rhs: i128) -> Result<i128, Error> {
    lhs.checked_add(rhs).ok_or(Error::Overflow)
}

impl Journal {
    pub fn new(
        openings: BTreeMap<String, OpeningBalance>,
        event_limit: usize,
    ) -> Result<Self, Error> {
        if openings.is_empty() || event_limit == 0 {
            return Err(Error::InvalidBatch);
        }
        let wallets = openings
            .into_iter()
            .map(|(id, opening)| {
                if id.is_empty() || opening.currency.is_empty() {
                    return Err(Error::InvalidBatch);
                }
                let equity = add(opening.cash, opening.marked_assets)?;
                Ok((
                    id,
                    Wallet {
                        currency: opening.currency,
                        balance: ClosingBalance {
                            cash: opening.cash,
                            equity,
                        },
                    },
                ))
            })
            .collect::<Result<_, Error>>()?;
        Ok(Self {
            wallets,
            ids: BTreeSet::new(),
            last: None,
            event_limit,
        })
    }

    pub fn wallet(&self, key: &str) -> Option<ClosingBalance> {
        self.wallets.get(key).map(|wallet| wallet.balance)
    }

    /// Prepares and reconciles all entries before publishing sequence, balances or ids.
    pub fn commit(
        &mut self,
        events: &[JournalEvent],
        expected: &BTreeMap<String, ClosingBalance>,
    ) -> Result<(), Error> {
        self.commit_with(events, expected, |_| Ok(()))
    }

    /// The durable writer runs only after prevalidation. Hold the same owner
    /// lock across this call and publish only after the writer's transaction
    /// succeeds; a failed callback does not consume IDs or a sequence.
    pub fn commit_with(
        &mut self,
        events: &[JournalEvent],
        expected: &BTreeMap<String, ClosingBalance>,
        write_batch: impl FnOnce(&[JournalEvent]) -> Result<(), Error>,
    ) -> Result<(), Error> {
        if events.is_empty()
            || self
                .ids
                .len()
                .checked_add(events.len())
                .is_none_or(|size| size > self.event_limit)
        {
            return Err(Error::InvalidBatch);
        }
        let mut changes: BTreeMap<&str, Change> = BTreeMap::new();
        let mut ids = BTreeSet::new();
        let mut last = self.last;
        for event in events {
            if event.id.is_empty() {
                return Err(Error::InvalidBatch);
            }
            if event.postings.is_empty() && event.kind == EventKind::ValuationReady {
                // The first price can equal basis exactly. Check unchanged cash
                // and carrying equity without synthesizing a zero-atom leg.
                let wallet = self.wallets.keys().next().filter(|_| self.wallets.len() == 1)
                    .ok_or(Error::InvalidBatch)?;
                changes.entry(wallet).or_default();
            } else if event.postings.len() < 2 {
                return Err(Error::InvalidBatch);
            }
            if self.ids.contains(&event.id) || !ids.insert(event.id.as_str()) {
                return Err(Error::Replay);
            }
            let key = (event.timestamp_ns, event.sequence);
            if last.is_some_and(|previous| key <= previous) {
                return Err(Error::EventOrder);
            }
            last = Some(key);

            let mut balances = BTreeMap::new();
            for leg in &event.postings {
                let wallet = self.wallets.get(&leg.wallet).ok_or(Error::UnknownWallet)?;
                let change = changes.entry(leg.wallet.as_str()).or_default();
                if leg.atoms == 0 {
                    return Err(Error::InvalidPosting);
                }
                match (&leg.unit, leg.book) {
                    (Unit::Money(currency), book) if currency == &wallet.currency => match book {
                        Book::Cash | Book::InTransit => change.cash = add(change.cash, leg.atoms)?,
                        Book::MarkedAssets | Book::CostBasis | Book::Receivable => {
                            change.marked_assets = add(change.marked_assets, leg.atoms)?
                        }
                        Book::Pnl | Book::ExternalFlow | Book::RealizedPnl
                        | Book::ExecutionFee | Book::InterestIncome | Book::BorrowExpense => {
                            change.income = change
                                .income
                                .checked_sub(leg.atoms)
                                .ok_or(Error::Overflow)?;
                        }
                        Book::Counterparty => {}
                        Book::Position => return Err(Error::InvalidPosting),
                    },
                    (Unit::Quantity(instrument), Book::Position | Book::Counterparty)
                        if !instrument.is_empty() => {}
                    _ => return Err(Error::InvalidPosting),
                }
                let subtotal = balances.entry((&leg.wallet, &leg.unit)).or_insert(0);
                *subtotal = add(*subtotal, leg.atoms)?;
            }
            if balances.values().any(|&subtotal| subtotal != 0) {
                return Err(Error::UnbalancedUnit);
            }
        }

        if expected.len() != changes.len() {
            return Err(Error::InvalidBatch);
        }
        for (wallet, change) in changes {
            let observed = expected.get(wallet).ok_or(Error::InvalidBatch)?;
            let opening = self.wallets[wallet].balance;
            if add(opening.cash, change.cash)? != observed.cash {
                return Err(Error::CashBridge);
            }
            let assets_equity = add(add(opening.equity, change.cash)?, change.marked_assets)?;
            let income_equity = add(opening.equity, change.income)?;
            if assets_equity != observed.equity || income_equity != observed.equity {
                return Err(Error::EquityBridge);
            }
        }

        write_batch(events)?;

        for (id, balance) in expected {
            self.wallets.get_mut(id).expect("validated wallet").balance = *balance;
        }
        self.ids.extend(ids.into_iter().map(str::to_owned));
        self.last = last;
        Ok(())
    }
}

#[cfg(test)]
#[path = "unified_ledger_tests.rs"]
mod tests;
