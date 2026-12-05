//! One candidate wallet; instrument reducers retain their original position formulas.
use crate::cash_quantity::{Atom, ReducerError, ScaleSpec};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug)]
struct WalletState {
    assets: BTreeMap<String, (Option<Atom>, Atom)>,
    reservations: BTreeMap<String, Atom>,
    restricted: BTreeMap<String, Atom>,
    risk_reservations: BTreeMap<String, Atom>,
    stock_policy: Option<crate::stock_margin::StockMarginPolicy>,
    stock_borrow: BTreeMap<String,Atom>,
}
#[derive(Clone, Debug)]
pub struct CashWallet {
    cash: Arc<AtomicI64>,
    sequence: Arc<AtomicU64>,
    state: Arc<Mutex<WalletState>>,
    pub currency: String,
    pub money_scale: u32,
    pub money_increment: Atom,
}
pub(crate) struct CashWalletCheckpoint {
    cash: Atom,
    sequence: u64,
    state: WalletState,
}

impl CashWallet {
    pub(crate) fn same_wallet(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }

    pub(crate) fn cash_checkpoint(&self) -> Result<CashWalletCheckpoint, ReducerError> {
        let state = self.state.lock()
            .map_err(|_| ReducerError::InvalidValue("wallet_lock_poisoned"))?;
        Ok(CashWalletCheckpoint { cash: self.cash(), sequence: self.next_sequence(), state: state.clone() })
    }

    pub(crate) fn restore_cash_checkpoint(&self, before: CashWalletCheckpoint) -> Result<(), ReducerError> {
        let mut state = self.state.lock()
            .map_err(|_| ReducerError::InvalidValue("wallet_lock_poisoned"))?;
        *state = before.state;
        self.cash.store(before.cash, Ordering::SeqCst);
        self.sequence.store(before.sequence, Ordering::SeqCst);
        Ok(())
    }

    pub fn new(cash: Atom, currency: String, scales: &ScaleSpec) -> Result<Self, ReducerError> {
        scales.validate()?;
        if cash < 0 || currency.is_empty() || cash % scales.money_increment != 0 {
            return Err(ReducerError::InvalidValue("wallet_initial_cash"));
        }
        Ok(Self {
            cash: Arc::new(AtomicI64::new(cash)),
            sequence: Arc::new(AtomicU64::new(1)),
            state: Arc::new(Mutex::new(WalletState {
                assets: BTreeMap::new(),
                reservations: BTreeMap::new(),
                restricted: BTreeMap::new(), risk_reservations: BTreeMap::new(), stock_policy: None, stock_borrow:BTreeMap::new(),
            })),
            currency,
            money_scale: scales.money_scale,
            money_increment: scales.money_increment,
        })
    }
    pub fn cash(&self) -> Atom {
        self.cash.load(Ordering::SeqCst)
    }
    pub fn next_sequence(&self) -> u64 {
        self.sequence.load(Ordering::SeqCst)
    }
    pub fn sync(
        &self,
        instrument: &str,
        cash: Atom,
        market_value: Option<Atom>,
        receivable: Atom,
        sequence: u64,
    ) -> Result<(), ReducerError> {
        let next = sequence.checked_add(1).ok_or(ReducerError::Overflow)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| ReducerError::InvalidValue("wallet_lock_poisoned"))?;
        state
            .assets
            .insert(instrument.into(), (market_value, receivable));
        self.cash.store(cash, Ordering::SeqCst);
        self.sequence.store(next, Ordering::SeqCst);
        Ok(())
    }
    pub fn equity(&self) -> Result<Atom, ReducerError> {
        let state = self
            .state
            .lock()
            .map_err(|_| ReducerError::InvalidValue("wallet_lock_poisoned"))?;
        state
            .assets
            .values()
            .try_fold(self.cash(), |total, (value, receivable)| {
                total
                    .checked_add(value.ok_or(ReducerError::InvalidValue(
                        "wallet_required_mark_unavailable",
                    ))?)
                    .and_then(|sum| sum.checked_add(*receivable))
                    .ok_or(ReducerError::Overflow)
            })
    }
    pub fn receivable(&self) -> Result<Atom, ReducerError> {
        let state = self
            .state
            .lock()
            .map_err(|_| ReducerError::InvalidValue("wallet_lock_poisoned"))?;
        state.assets.values().try_fold(0i64, |total, (_, value)| {
            total.checked_add(*value).ok_or(ReducerError::Overflow)
        })
    }
    pub fn reserve(&self, instrument: &str, amount: Atom) -> Result<(), ReducerError> {
        if amount < 0 {
            return Err(ReducerError::InvalidValue("wallet_reservation"));
        }
        self.state
            .lock()
            .map_err(|_| ReducerError::InvalidValue("wallet_lock_poisoned"))?
            .reservations
            .insert(instrument.into(), amount);
        Ok(())
    }
    pub fn reserved(&self) -> Result<Atom, ReducerError> {
        self.state
            .lock()
            .map_err(|_| ReducerError::InvalidValue("wallet_lock_poisoned"))?
            .reservations
            .values()
            .try_fold(0i64, |total, value| {
                total.checked_add(*value).ok_or(ReducerError::Overflow)
            })
    }
}

impl CashWallet {
 pub fn enable_stock_margin(&self,policy:crate::stock_margin::StockMarginPolicy)->Result<(),ReducerError> {
  let mut state=self.state.lock().map_err(|_|ReducerError::InvalidValue("wallet_lock_poisoned"))?;
  if !state.assets.is_empty() || state.stock_policy.is_some() {return Err(ReducerError::InvalidValue("stock_margin_wallet_already_started"));}
  state.stock_policy=Some(policy);Ok(())
 }
 pub fn stock_policy(&self)->Result<Option<crate::stock_margin::StockMarginPolicy>,ReducerError> {Ok(self.state.lock().map_err(|_|ReducerError::InvalidValue("wallet_lock_poisoned"))?.stock_policy.clone())}
 pub fn restricted(&self)->Result<Atom,ReducerError> {self.state.lock().map_err(|_|ReducerError::InvalidValue("wallet_lock_poisoned"))?.restricted.values().try_fold(0i64,|n,v|n.checked_add(*v).ok_or(ReducerError::Overflow))}
 pub fn gross_exposure(&self)->Result<Atom,ReducerError> {self.state.lock().map_err(|_|ReducerError::InvalidValue("wallet_lock_poisoned"))?.assets.values().try_fold(0i64,|n,(v,_)|n.checked_add(v.ok_or(ReducerError::InvalidValue("wallet_required_mark_unavailable"))?.checked_abs().ok_or(ReducerError::Overflow)?).ok_or(ReducerError::Overflow))}
 pub fn risk_reserved(&self)->Result<Atom,ReducerError> {self.state.lock().map_err(|_|ReducerError::InvalidValue("wallet_lock_poisoned"))?.risk_reservations.values().try_fold(0i64,|n,v|n.checked_add(*v).ok_or(ReducerError::Overflow))}
 pub fn sync_stock_risk(&self,instrument:&str,restricted:Atom)->Result<(),ReducerError> {
  if restricted<0 {return Err(ReducerError::InvalidValue("restricted_short_proceeds"));}
  self.state.lock().map_err(|_|ReducerError::InvalidValue("wallet_lock_poisoned"))?.restricted.insert(instrument.into(),restricted);Ok(())
 }
 pub fn reserve_stock_risk(&self,instrument:&str,amount:Atom)->Result<(),ReducerError> {
  if amount<0 {return Err(ReducerError::InvalidValue("stock_margin_reservation"));}
  self.state.lock().map_err(|_|ReducerError::InvalidValue("wallet_lock_poisoned"))?.risk_reservations.insert(instrument.into(),amount);Ok(())
 }
 pub fn sync_stock_borrow(&self,instrument:&str,amount:Atom)->Result<(),ReducerError> {if amount<0 {return Err(ReducerError::InvalidValue("stock_borrow_total"));}self.state.lock().map_err(|_|ReducerError::InvalidValue("wallet_lock_poisoned"))?.stock_borrow.insert(instrument.into(),amount);Ok(())}
 pub fn stock_margin_snapshot(&self)->Result<Option<serde_json::Value>,ReducerError> {
  self.stock_policy()?.map(|p|{let mut v=p.snapshot(self.cash(),self.equity()?,self.gross_exposure()?,self.restricted()?,self.reserved()?,self.risk_reserved()?)?;let paid=self.state.lock().map_err(|_|ReducerError::InvalidValue("wallet_lock_poisoned"))?.stock_borrow.values().try_fold(0i64,|n,v|n.checked_add(*v).ok_or(ReducerError::Overflow))?;v["borrow_cost_atoms"]=serde_json::json!(paid.to_string());Ok(v)}).transpose()
 }
 pub fn interest_principal(&self) -> Result<Atom, ReducerError> {
     let free = self.free_cash()?;
     let Some(policy) = self.stock_policy()? else { return Ok(free); };
     let required = policy.requirement(self.gross_exposure()?, false)?;
     let risk_reserved = self.risk_reserved()?;
     let excess = self.equity()?.checked_sub(required)
         .and_then(|v| v.checked_sub(risk_reserved)).ok_or(ReducerError::Overflow)?;
     Ok(free.min(excess.max(0)))
 }
 pub fn free_cash(&self)->Result<Atom,ReducerError> {self.cash().checked_sub(self.restricted()?).and_then(|v|v.checked_sub(self.reserved().ok()?)).map(|v|v.max(0)).ok_or(ReducerError::Overflow)}
}
