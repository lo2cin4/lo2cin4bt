//! Explicit simulated stock margin policy and signed position arithmetic.
//! The original matcher/reducer owns events, source identity, cash and cycles.
use crate::cash_quantity::{Atom, ReducerError, ScaleSpec, Side, price_quantity_to_money};
use serde_json::{Value,json};
#[derive(Clone,Debug,PartialEq,Eq)]
pub struct StockMarginPolicy {pub initial_bps:Atom,pub maintenance_bps:Atom,pub borrow_bps:Atom,pub day_count:Atom}
fn exact_bps(v:&Value)->Result<Atom,ReducerError> {
 let text=v.as_number().ok_or(ReducerError::InvalidValue("stock_margin_exact_ratio"))?.to_string();
 if text.starts_with('-') || text.contains(['e','E']) {return Err(ReducerError::InvalidValue("stock_margin_exact_ratio"));}
 let (whole,frac)=text.split_once('.').unwrap_or((&text,""));
 if frac.len()>4 && frac[4..].bytes().any(|b|b!=b'0') {return Err(ReducerError::Precision("stock_margin_bps"));}
 let fraction=format!("{:0<4}",&frac[..frac.len().min(4)]).parse::<Atom>().map_err(|_|ReducerError::InvalidValue("stock_margin_exact_ratio"))?;
 whole.parse::<Atom>().map_err(|_|ReducerError::InvalidValue("stock_margin_exact_ratio"))?.checked_mul(10_000).and_then(|n|n.checked_add(fraction)).ok_or(ReducerError::Overflow)
}
impl StockMarginPolicy {
 pub fn parse(v:&Value)->Result<Self,ReducerError> {
  let map=v.as_object().ok_or(ReducerError::InvalidValue("stock_margin_policy_shape"))?;
  let fields=["schema_version","initial_margin_ratio","maintenance_margin_ratio","short_sale_proceeds","short_borrow_rate_annual","borrow_day_count","borrow_clock","borrow_availability","borrow_cost_status"];
  if map.len()!=fields.len() || map.keys().any(|k|!fields.contains(&k.as_str())) || v["schema_version"]!="stock_margin_policy.v1" || v["short_sale_proceeds"]!="restricted" || v["borrow_clock"]!="held_short_each_financial_session_close" || v["borrow_availability"]!="assumed_available" {return Err(ReducerError::InvalidValue("stock_margin_policy_contract"));}
  let p=Self {initial_bps:exact_bps(&v["initial_margin_ratio"])?,maintenance_bps:exact_bps(&v["maintenance_margin_ratio"])?,borrow_bps:exact_bps(&v["short_borrow_rate_annual"])?,day_count:v["borrow_day_count"].as_i64().ok_or(ReducerError::InvalidValue("borrow_day_count"))?};
  if !(1..=10_000).contains(&p.initial_bps) || !(1..=p.initial_bps).contains(&p.maintenance_bps) || !(0..=10_000).contains(&p.borrow_bps) || !(1..=366).contains(&p.day_count) || (p.borrow_bps==0 && v["borrow_cost_status"]!="not_modeled_zero_input") || (p.borrow_bps>0 && v["borrow_cost_status"]!="modeled") {return Err(ReducerError::InvalidValue("stock_margin_policy_limits"));}
  Ok(p)
 }
 pub fn requirement(&self,gross:Atom,maintenance:bool)->Result<Atom,ReducerError> {ceil_money(gross as i128*if maintenance {self.maintenance_bps}else{self.initial_bps} as i128,10_000,1)}
 pub fn borrow_fee(&self,short_notional:Atom,increment:Atom)->Result<Atom,ReducerError> {ceil_money(short_notional as i128*self.borrow_bps as i128,10_000i128*self.day_count as i128,increment)}
 pub fn snapshot(&self,cash:Atom,nav:Atom,gross:Atom,restricted:Atom,cash_reserves:Atom,risk_reserves:Atom)->Result<Value,ReducerError> {
  let initial=self.requirement(gross,false)?;let maintenance=self.requirement(gross,true)?;
  Ok(json!({"schema_version":"stock_margin_snapshot.v1","physical_cash_atoms":cash.to_string(),"nav_atoms":nav.to_string(),"gross_exposure_atoms":gross.to_string(),"restricted_short_proceeds_atoms":restricted.to_string(),"buy_reservation_atoms":cash_reserves.to_string(),"risk_reservation_atoms":risk_reserves.to_string(),"free_cash_atoms":cash.checked_sub(restricted).and_then(|v|v.checked_sub(cash_reserves)).ok_or(ReducerError::Overflow)?.max(0).to_string(),"initial_margin_atoms":initial.to_string(),"maintenance_margin_atoms":maintenance.to_string(),"available_initial_margin_atoms":nav.checked_sub(initial).and_then(|v|v.checked_sub(risk_reserves)).ok_or(ReducerError::Overflow)?.to_string(),"maintenance_breached":nav<maintenance,"borrow_availability":"assumed_available"}))
 }
}
fn ceil_money(n:i128,d:i128,increment:Atom)->Result<Atom,ReducerError> {
 if n<0 || d<=0 || increment<=0 {return Err(ReducerError::InvalidValue("stock_margin_rounding"));}
 let divisor=d.checked_mul(increment as i128).ok_or(ReducerError::Overflow)?;
 let ticks=n/divisor+i128::from(n%divisor!=0);Atom::try_from(ticks.checked_mul(increment as i128).ok_or(ReducerError::Overflow)?).map_err(|_|ReducerError::Overflow)
}
pub fn signed_value(price:Atom,quantity:Atom,scales:&ScaleSpec)->Result<Atom,ReducerError> {
 if quantity==0 {return Ok(0);}
 price_quantity_to_money(price,quantity.checked_abs().ok_or(ReducerError::Overflow)?,scales)?.checked_mul(quantity.signum()).ok_or(ReducerError::Overflow)
}
#[derive(Debug)]
pub struct SignedFill {pub cash:Atom,pub quantity:Atom,pub basis:Atom,pub fees:Atom,pub realized_delta:Atom,pub closes_cycle:bool}
#[expect(clippy::too_many_arguments, reason = "Keep quantities, balances, costs and provenance explicit at the accounting boundary")]
pub fn fill(cash:Atom,held:Atom,basis:Atom,entry_fees:Atom,side:Side,q:Atom,gross:Atom,fee:Atom)->Result<SignedFill,ReducerError> {
 if q<=0 || gross<0 || fee<0 {return Err(ReducerError::InvalidValue("signed_fill_atoms"));}
 let direction=if side==Side::Buy {1}else{-1};let opening=held==0 || held.signum()==direction;
 let cash=if side==Side::Buy {cash.checked_sub(gross).and_then(|v|v.checked_sub(fee))}else{cash.checked_add(gross).and_then(|v|v.checked_sub(fee))}.ok_or(ReducerError::Overflow)?;
 if cash<0 {return Err(ReducerError::NegativeCash);}
 if opening {return Ok(SignedFill{cash,quantity:held.checked_add(q.checked_mul(direction).ok_or(ReducerError::Overflow)?).ok_or(ReducerError::Overflow)?,basis:basis.checked_add(gross).ok_or(ReducerError::Overflow)?,fees:entry_fees.checked_add(fee).ok_or(ReducerError::Overflow)?,realized_delta:0,closes_cycle:false});}
 let absolute=held.checked_abs().ok_or(ReducerError::Overflow)?;if q>absolute {return Err(ReducerError::InvalidTransition("signed_fill_cross_zero_requires_separate_cycles"));}
 let allocate=|pool:Atom|->Result<Atom,ReducerError>{if q==absolute {Ok(pool)}else{Atom::try_from(pool as i128*q as i128/absolute as i128).map_err(|_|ReducerError::Overflow)}};
 let allocated=allocate(basis)?;let allocated_fee=allocate(entry_fees)?;
 let realized=if held>0 {gross.checked_sub(allocated)}else{allocated.checked_sub(gross)}.and_then(|v|v.checked_sub(allocated_fee)).and_then(|v|v.checked_sub(fee)).ok_or(ReducerError::Overflow)?;
 Ok(SignedFill{cash,quantity:held.checked_add(q.checked_mul(direction).ok_or(ReducerError::Overflow)?).ok_or(ReducerError::Overflow)?,basis:basis-allocated,fees:entry_fees-allocated_fee,realized_delta:realized,closes_cycle:q==absolute})
}

#[derive(Debug)]
pub struct StockPlanning {
 pub cash:Atom,pub quantity:Atom,pub basis:Atom,pub entry_fees:Atom,
 pub policy:StockMarginPolicy,pub other_nav:Atom,pub other_gross:Atom,pub other_restricted:Atom,
}
impl StockPlanning {
 pub fn new(account:&crate::cash_quantity::CashQuantityReducer)->Result<Self,ReducerError> {
  let s=account.snapshot();let wallet=account.wallet();let p=wallet.stock_policy()?.ok_or(ReducerError::InvalidValue("stock_margin_required"))?;
  let own=if s.position.quantity==0 {0}else{signed_value(account.position_mark().ok_or(ReducerError::InvalidValue("required_mark_unavailable"))?,s.position.quantity,&account.config_scales())?};
  Ok(Self {cash:wallet.cash(),quantity:s.position.quantity,basis:s.position.gross_basis,entry_fees:s.position.entry_fee_pool,policy:p,
   other_nav:wallet.equity()?.checked_sub(wallet.cash()).and_then(|v|v.checked_sub(own)).ok_or(ReducerError::Overflow)?,
   other_gross:wallet.gross_exposure()?.checked_sub(own.checked_abs().ok_or(ReducerError::Overflow)?).ok_or(ReducerError::Overflow)?,
   other_restricted:wallet.restricted()?.checked_sub(if s.position.quantity<0 {s.position.gross_basis}else{0}).ok_or(ReducerError::Overflow)?})
 }
 #[expect(clippy::too_many_arguments, reason = "Keep quantities, balances, costs and provenance explicit at the accounting boundary")]
 pub fn permits(&self,side:Side,q:Atom,price:Atom,fee:Atom,other_cash:Atom,other_margin:Atom,scales:&ScaleSpec,raw_quote:Atom)->Result<bool,ReducerError> {
  let gross=price_quantity_to_money(price,q,scales)?;
  let f=match fill(self.cash,self.quantity,self.basis,self.entry_fees,side,q,gross,fee) {Ok(f)=>f,Err(ReducerError::NegativeCash)=>return Ok(false),Err(e)=>return Err(e)};
  let restricted=self.other_restricted.checked_add(if f.quantity<0 {f.basis}else{0}).ok_or(ReducerError::Overflow)?;
  if f.cash.checked_sub(restricted).and_then(|v|v.checked_sub(other_cash)).ok_or(ReducerError::Overflow)?<0 {return Ok(false);}
  let increasing=self.quantity==0 || self.quantity.signum()==if side==Side::Buy {1}else{-1};
  if increasing {
   let mv=signed_value(raw_quote,f.quantity,scales)?;
   let nav=self.other_nav.checked_add(f.cash).and_then(|v|v.checked_add(mv)).ok_or(ReducerError::Overflow)?;
   let gross=self.other_gross.checked_add(mv.checked_abs().ok_or(ReducerError::Overflow)?).ok_or(ReducerError::Overflow)?;
   if self.policy.requirement(gross,false)?.checked_add(other_margin).ok_or(ReducerError::Overflow)?>nav {return Ok(false);}
  }
  Ok(true)
 }
 pub fn apply(&mut self,side:Side,q:Atom,price:Atom,fee:Atom,scales:&ScaleSpec)->Result<(),ReducerError> {
  let f=fill(self.cash,self.quantity,self.basis,self.entry_fees,side,q,price_quantity_to_money(price,q,scales)?,fee)?;
  self.cash=f.cash;self.quantity=f.quantity;self.basis=f.basis;self.entry_fees=f.fees;Ok(())
 }
}

pub(crate) const MISSING_OPEN_REFERENCE: &str = concat!(
    "initial_nonzero_target_requires_completed_reference: no completed session exists before start_date ",
    "(possible IPO boundary). Move start_date at least one trading session after the IPO, ",
    "use offset_bars=1, or use close execution that does not require previous_completed_close."
);

pub fn initial_reference_session(previous:Option<&str>,first:&str,first_nonzero_intent:bool)->Result<(String,bool),ReducerError> {
    match previous {
        Some(label) => Ok((label.to_owned(), false)),
        None if !first_nonzero_intent => Ok((first.to_owned(), true)),
        None => Err(ReducerError::InvalidValue(MISSING_OPEN_REFERENCE)),
    }
}

#[cfg(test)]
mod tests {
 use super::*;
 use crate::cash_quantity::{ReducerConfig,ReducerIdentity,CashQuantityReducer};
 use crate::cash_execution_matcher::{ExecutionMatcher,EventKey,ExplicitOrderIntent,ReferenceQuote,TimeInForce,MatchingEvent,PriorCompletedCapacity};
 fn policy(initial:f64)->StockMarginPolicy {StockMarginPolicy::parse(&json!({"schema_version":"stock_margin_policy.v1","initial_margin_ratio":initial,"maintenance_margin_ratio":0.25,"short_sale_proceeds":"restricted","short_borrow_rate_annual":0.0,"borrow_day_count":252,"borrow_clock":"held_short_each_financial_session_close","borrow_availability":"assumed_available","borrow_cost_status":"not_modeled_zero_input"})).unwrap()}
 fn config(symbol:&str)->ReducerConfig {ReducerConfig {scales:ScaleSpec{price_scale:2,quantity_scale:0,money_scale:2,price_increment:1,quantity_increment:1,money_increment:1},initial_cash:10_000,identity:ReducerIdentity{execution_id:"e".into(),candidate_id:"c".into(),account_id:"a".into(),strategy_id:"s".into(),base_currency:"USD".into(),instrument:symbol.into()}}}
 fn account(symbol:&str,wallet:&crate::cash_wallet::CashWallet)->ExecutionMatcher {
  let mut m=ExecutionMatcher::new(config(symbol)).unwrap();m.attach_shared_account(wallet.clone(),None).unwrap();
  m.apply_mark(&format!("initial-{symbol}"),EventKey{effective_time:1,sequence:wallet.next_sequence()},Some(1000)).unwrap();m
 }
 #[expect(clippy::too_many_arguments, reason = "Keep each test order’s symbol, clock and economic inputs visible")]
 fn order(m:&mut ExecutionMatcher,w:&crate::cash_wallet::CashWallet,symbol:&str,side:Side,q:Atom,price:Atom,time:i64,id:&str)->Atom {
  let identity=config(symbol).identity;
  m.admit_conditional_cash_order(ExplicitOrderIntent{cash_budget_limit_atoms:None,order_metadata:None,event_id:format!("{id}-submit"),order_id:id.into(),side,quantity:q,
   submitted_at:EventKey{effective_time:time,sequence:w.next_sequence()},activation:EventKey{effective_time:time,sequence:w.next_sequence()},
   reference:ReferenceQuote{price,available_at:EventKey{effective_time:time-1,sequence:0},identity:identity.clone()},time_in_force:TimeInForce::IocMarket}).unwrap();
  let outcome=m.activate_scheduled_bar_proxy(MatchingEvent{event_id:format!("{id}-match"),key:EventKey{effective_time:time,sequence:w.next_sequence()},raw_price:price,
   capacity:Some(PriorCompletedCapacity{quantity:100,completed_at:EventKey{effective_time:time-1,sequence:0},source_id:format!("{id}-prior"),identity:identity.clone()}),identity}).unwrap();
  outcome.fills.iter().map(|f|f.quantity).sum()
 }
 #[test]
 fn r2_short_dividend_borrow_split_composite() {
  let scales=config("S").scales;let w=crate::cash_wallet::CashWallet::new(10_000,"USD".into(),&scales).unwrap();let mut p=policy(1.0);p.borrow_bps=30;w.enable_stock_margin(p.clone()).unwrap();let mut m=account("S",&w);
  assert_eq!(order(&mut m,&w,"S",Side::Sell,4,1000,2,"short-before-ex"),4);
  let dividend=crate::cash_quantity::cash_event_sink::CorporateActionPayloadV1{simulation_resolution:None,corporate_action_knowledge:None,settlement_policy:None,source_action_id:"div-source".into(),source_row_id:"div-row".into(),kind:"dividend_receivable".into(),per_share_money_atoms:Some("100".into()),split_numerator:1,split_denominator:1,eligible_quantity_atoms:"-4".into(),per_share_money_scale:2,parent_action_id:None,simulated_settlement:None,settlement_money_atoms:None};
  m.apply_stock_action("div",&EventKey{effective_time:3,sequence:w.next_sequence()},dividend.clone()).unwrap();assert_eq!(m.snapshot().unwrap().reducer.corporate_action_receivable_atoms,-400);assert_eq!(w.cash(),14_000);
  let mut split=dividend.clone();split.source_action_id="split-source".into();split.source_row_id="split-row".into();split.kind="split".into();split.per_share_money_atoms=None;split.split_numerator=2;
  m.apply_stock_action("split",&EventKey{effective_time:4,sequence:w.next_sequence()},split).unwrap();assert_eq!(m.snapshot().unwrap().reducer.position.quantity,-8);assert_eq!(m.snapshot().unwrap().reducer.position.gross_basis,4000);assert_eq!(w.equity().unwrap(),9600);
  m.apply_mark("published-close",EventKey{effective_time:5,sequence:w.next_sequence()},Some(500)).unwrap();
  let source=crate::cash_quantity::cash_event_sink::StockBorrowPayloadV1{schema_version:"stock_borrow_source.v1".into(),session_label:"2025-01-02".into(),source_row_id:"close-row".into()};
  assert_eq!(p.borrow_fee(4000,1).unwrap(),1);let key=EventKey{effective_time:5,sequence:w.next_sequence()};
  assert!(m.apply_stock_borrow("wrong-fee",key.clone(),source.clone(),8,500,0).is_err());
  m.apply_stock_borrow("a::stock-borrow::S::2025-01-02",key.clone(),source.clone(),8,500,1).unwrap();let paid=w.cash();assert_eq!(paid,13_999);assert_eq!(w.stock_margin_snapshot().unwrap().unwrap()["borrow_cost_atoms"],"1");
  assert!(m.apply_stock_borrow("a::stock-borrow::S::2025-01-02",key,source.clone(),8,500,1).is_err());assert_eq!(w.cash(),paid);
  assert!(m.apply_stock_borrow("second-id-same-session",EventKey{effective_time:5,sequence:w.next_sequence()},source,8,500,1).is_err());
  let mut settlement=dividend;settlement.source_action_id="div-row::dividend_simulated_settlement".into();settlement.kind="dividend_simulated_settlement".into();settlement.parent_action_id=Some("div-source".into());settlement.simulated_settlement=Some(crate::cash_quantity::cash_event_sink::SimulatedDividendSettlementV1{schema_version:"simulated_dividend_settlement.v1".into(),delay_calendar_days:30,due_calendar_date:"2025-02-01".into(),effective_session_label:"2025-02-03".into(),effective_time_ns:6,settlement_source:"simulation_policy_not_provider_payment".into()});
  m.apply_stock_action("settle",&EventKey{effective_time:6,sequence:w.next_sequence()},settlement).unwrap();assert_eq!(w.cash(),13_599);assert_eq!(m.snapshot().unwrap().reducer.corporate_action_receivable_atoms,0);
  assert_eq!(order(&mut m,&w,"S",Side::Buy,8,500,7,"cover"),8);assert_eq!(w.cash(),9599);assert_eq!(w.equity().unwrap(),9599);assert_eq!(m.snapshot().unwrap().reducer.position.realized,-1);
  assert!(crate::stock_margin_source::clock_available(1_000_000_000,2_000_000_000,3_000_000_000,4_000_000_000));assert!(!crate::stock_margin_source::clock_available(1_000_000_000,2_000_000_000,1_000_000_000,4_000_000_000));
 }
 #[test]
 fn partial_rebalance_crosses_zero_with_whole_lot_margin_conservation() {
     let scales = config("A").scales;
     let wallet = crate::cash_wallet::CashWallet::new(10_000, "USD".into(), &scales).unwrap();
     wallet.enable_stock_margin(policy(0.5)).unwrap();
     let mut matcher = account("A", &wallet);
     assert_eq!(order(&mut matcher, &wallet, "A", Side::Buy, 1, 1000, 2, "long"), 1);
     let held = matcher.snapshot().unwrap().reducer.position.quantity;
     let fraction = crate::cash_execution_matcher::ExactWeight::from_json(&json!(0.25)).unwrap();
     let target = crate::cash_execution_matcher::derive_adjusted_quantity(
         -9000, 1, 1000, &scales, held, Some(&fraction),
     ).unwrap();
     // +1 lot to -9 lots at one quarter speed gives -1.5 lots, truncated toward zero.
     assert_eq!(target, -1);
     assert_eq!(order(&mut matcher, &wallet, "A", Side::Sell, held, 1000, 3, "flatten"), held);
     assert_eq!(wallet.equity().unwrap(), 10_000);
     assert_eq!(order(&mut matcher, &wallet, "A", Side::Sell, -target, 1000, 4, "short"), 1);
     assert_eq!(matcher.snapshot().unwrap().reducer.position.quantity, -1);
     assert_eq!((wallet.cash(), wallet.restricted().unwrap(), wallet.equity().unwrap()),
                (11_000, 1000, 10_000));
 }
 #[test]
 fn r2_shared_stock_margin_signed_cycles_and_risk_composite() {
  assert_eq!(initial_reference_session(None,"2025-02-24",false).unwrap(),("2025-02-24".into(),true));
  assert!(initial_reference_session(None,"2025-02-24",true).is_err());
  assert_eq!(initial_reference_session(Some("2025-02-21"),"2025-02-24",true).unwrap(),("2025-02-21".into(),false));
  let scales=config("A").scales;assert_eq!(signed_value(1000,-2,&scales).unwrap(),-2000);assert_eq!(signed_value(1000,2,&scales).unwrap(),2000);assert_eq!(signed_value(1000,0,&scales).unwrap(),0);assert!(price_quantity_to_money(1000,-2,&scales).is_err());let w=crate::cash_wallet::CashWallet::new(10_000,"USD".into(),&scales).unwrap();w.enable_stock_margin(policy(0.5)).unwrap();
  let mut a=account("A",&w);let mut b=account("B",&w);
  assert_eq!(order(&mut b,&w,"B",Side::Sell,10,1000,2,"short"),10);
  assert_eq!(w.cash(),20_000);assert_eq!(w.restricted().unwrap(),10_000);assert_eq!(w.free_cash().unwrap(),10_000);assert_eq!(w.equity().unwrap(),10_000);
  assert_eq!(order(&mut a,&w,"A",Side::Buy,20,1000,3,"long"),10); // short proceeds cannot fund an extra ten shares.
  assert_eq!(w.cash(),10_000);assert_eq!(w.free_cash().unwrap(),0);assert_eq!(w.gross_exposure().unwrap(),20_000);assert_eq!(w.risk_reserved().unwrap(),0);
  assert_eq!(order(&mut b,&w,"B",Side::Sell,1,1000,4,"over-margin"),0);
  assert_eq!(order(&mut b,&w,"B",Side::Buy,5,800,5,"partial-cover"),5);assert_eq!(w.restricted().unwrap(),5000);assert_eq!(b.snapshot().unwrap().reducer.position.gross_basis,5000);
  assert_eq!(order(&mut a,&w,"A",Side::Sell,10,1200,6,"close-long"),10);
  assert_eq!(order(&mut b,&w,"B",Side::Buy,5,800,7,"close-short"),5);assert_eq!(w.cash(),14_000);assert_eq!(w.restricted().unwrap(),0);assert_eq!(w.equity().unwrap(),14_000);
  assert_eq!(a.snapshot().unwrap().reducer.position.realized,2000);assert_eq!(b.snapshot().unwrap().reducer.position.realized,2000);
  assert_eq!(order(&mut b,&w,"B",Side::Buy,2,1000,8,"opposite-cycle"),2);assert_eq!(b.snapshot().unwrap().reducer.position.cycle_id,Some(2));
  assert_eq!(order(&mut b,&w,"B",Side::Sell,2,1000,9,"close-opposite"),2);assert_eq!(b.snapshot().unwrap().reducer.closed_cycle_count,2);
  assert!(fill(10_000,-2,2000,0,Side::Buy,3,3000,0).is_err());
  let legacy=CashQuantityReducer::new(config("C")).unwrap();assert!(legacy.wallet().stock_policy().unwrap().is_none());
  let mut legacy_matcher=ExecutionMatcher::new(config("C")).unwrap();
  assert!(matches!(legacy_matcher.admit(ExplicitOrderIntent{cash_budget_limit_atoms:None,order_metadata:None,event_id:"legacy-short".into(),order_id:"legacy-short".into(),side:Side::Sell,quantity:1,
    submitted_at:EventKey{effective_time:2,sequence:1},activation:EventKey{effective_time:2,sequence:2},reference:ReferenceQuote{price:1000,available_at:EventKey{effective_time:1,sequence:0},identity:config("C").identity},time_in_force:TimeInForce::IocMarket}),Err(crate::cash_execution_matcher::MatcherError::SellReservationExceeded)));
  let price_gap=StockPlanning{cash:10_000,quantity:0,basis:0,entry_fees:0,policy:policy(1.0),other_nav:0,other_gross:0,other_restricted:0};
  assert!(!price_gap.permits(Side::Sell,10,999,10,0,0,&scales,1000).unwrap()); // raw quote exposure includes sell slippage loss.
  assert!(price_gap.permits(Side::Sell,9,999,9,0,0,&scales,1000).unwrap());
  assert!(crate::stock_margin_source::clock_available(1_000_000_000,2_000_000_000,3_000_000_000,4_000_000_000));
  assert!(!crate::stock_margin_source::clock_available(1_000_000_000,2_000_000_000,1_500_000_000,4_000_000_000));
  assert!(!crate::stock_margin_source::clock_available(1_000_000_000,2_000_000_000,4_000_000_000,4_000_000_000));
  assert_eq!(fill(0,-1,1000,0,Side::Buy,1,2000,0).err(),Some(ReducerError::NegativeCash));
  // Shared published-close maintenance breach; next legal quote is reduce-only.
  let w=crate::cash_wallet::CashWallet::new(10_000,"USD".into(),&scales).unwrap();w.enable_stock_margin(policy(0.5)).unwrap();let mut a=account("A",&w);let mut b=account("B",&w);
  order(&mut b,&w,"B",Side::Sell,10,1000,2,"risk-short");order(&mut a,&w,"A",Side::Buy,10,1000,3,"risk-long");
  a.apply_mark("gap-A",EventKey{effective_time:4,sequence:w.next_sequence()},Some(900)).unwrap();b.apply_mark("gap-B",EventKey{effective_time:4,sequence:w.next_sequence()},Some(1800)).unwrap();
  assert_eq!(w.stock_margin_snapshot().unwrap().unwrap()["maintenance_breached"],true);
  assert_eq!(order(&mut a,&w,"A",Side::Buy,1,900,5,"blocked-new-risk"),0);
  assert_eq!(order(&mut a,&w,"A",Side::Sell,10,900,6,"forced-long-reduction"),10);assert_eq!(order(&mut b,&w,"B",Side::Buy,10,1800,6,"forced-short-cover"),10);
  assert_eq!(w.equity().unwrap(),1000);assert_eq!(w.stock_margin_snapshot().unwrap().unwrap()["maintenance_breached"],false);
  // Calendar pair uses one shared NAV at same open and flattens both legs at same close.
  let pair=crate::cash_wallet::CashWallet::new(10_000,"USD".into(),&scales).unwrap();pair.enable_stock_margin(policy(0.5)).unwrap();let mut spy=account("SPY",&pair);let mut qqq=account("QQQ",&pair);
  assert_eq!(order(&mut qqq,&pair,"QQQ",Side::Sell,10,1000,2,"pair-open-short"),10);assert_eq!(order(&mut spy,&pair,"SPY",Side::Buy,10,1000,2,"pair-open-long"),10);assert_eq!(pair.equity().unwrap(),10_000);
  assert_eq!(order(&mut spy,&pair,"SPY",Side::Sell,10,1100,4,"pair-close-long"),10);assert_eq!(order(&mut qqq,&pair,"QQQ",Side::Buy,10,900,4,"pair-close-short"),10);assert_eq!(spy.snapshot().unwrap().reducer.position.quantity,0);assert_eq!(qqq.snapshot().unwrap().reducer.position.quantity,0);assert_eq!(pair.equity().unwrap(),12_000);assert_eq!(pair.restricted().unwrap(),0);
  let mut unknown=json!({"schema_version":"stock_margin_policy.v0"});assert!(StockMarginPolicy::parse(&unknown).is_err());unknown=json!({"initial_margin_ratio":0});assert!(StockMarginPolicy::parse(&unknown).is_err());
 }
}
