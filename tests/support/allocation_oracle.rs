// Independent test-only cash/asset-value oracle. No lo2cin4bt crate imports.
// Input: CSV row (date, prices...), CLI target weights, fee rate. Year-start
// targets are precommitted; prices only value previous holdings before trading.
use std::{env,fs};
fn main() {
 let args:Vec<String>=env::args().collect();
 let raw=fs::read_to_string(&args[1]).unwrap();
 let target:Vec<f64>=args[2].split(',').map(|x|x.parse().unwrap()).collect();
 let rate:f64=args[3].parse().unwrap();
 let mut lines=raw.lines(); let header:Vec<&str>=lines.next().unwrap().split(',').collect();
 let n=target.len(); let mut value=vec![0.0;n]; let mut last=vec![0.0;n];
 let mut cash=100.0; let mut nav=100.0; let mut year=String::new();
 println!("index,date,asset,pre_nav,nav,cash,cash_weight,weight,drift,pnl,fee,contribution,turnover,cost_drag,portfolio_return,net_return,asset_value");
 for (idx,line) in lines.enumerate() {
  let cells:Vec<&str>=line.split(',').collect(); let date=cells[0];
  let price:Vec<f64>=cells[1..].iter().map(|x|x.parse().unwrap()).collect();
  let previous=nav; let mut pnl=vec![0.0;n];
  for i in 0..n { if idx>0 {pnl[i]=(value[i]/last[i])*(price[i]-last[i]);value[i]+=pnl[i];} }
  let before=cash+value.iter().sum::<f64>();
  let rebalance=year!=date[..4];
  let drift:Vec<f64>=value.iter().map(|x|x/before).collect();
  let mut amount=vec![0.0;n];
  if rebalance { for i in 0..n {amount[i]=(target[i]*before-value[i]).abs();} }
  let fees:Vec<f64>=amount.iter().map(|x|x*rate).collect();
  let total_fee=fees.iter().sum::<f64>(); nav=before-total_fee;
  if rebalance { for i in 0..n {value[i]=nav*target[i];} cash=nav*(1.0-target.iter().sum::<f64>()); }
  let turnover=amount.iter().sum::<f64>()/before;
  for i in 0..n { println!("{idx},{date},{},{before:.17},{nav:.17},{cash:.17},{:.17},{:.17},{:.17},{:.17},{:.17},{:.17},{turnover:.17},{:.17},{:.17},{:.17},{:.17}",header[i+1],cash/nav,value[i]/nav,drift[i],pnl[i],fees[i],pnl[i]/previous,total_fee/before,(before-previous)/previous,(nav-previous)/previous,value[i]); }
  last=price; year=date[..4].to_string();
 }
}