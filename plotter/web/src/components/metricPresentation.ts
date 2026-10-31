/** Display roles only. Ratios, counts, durations and volatility have no PnL direction. */
const directional = new Set(['total_return','cagr','max_drawdown','mdd','intraday_max_drawdown','average_drawdown','avg_trade_return','mean_net_cycle_return_fraction','excess_return','bah_total_return','bah_cagr','bah_max_drawdown','net_pnl','average_win','average_loss','gross_loss','gross_profit','best_month','worst_month','var_95','cvar_95','var_99','cvar_99'])
export function metricTone(key:string,value:unknown):string {
  if (!directional.has(key) || typeof value!=='number' || !Number.isFinite(value) || value===0) return 'tone-neutral'
  return value>0?'tone-positive':'tone-negative'
}
/** Inspect the sign of saved exact money; never coerce it to a floating-point value. */
export function pnlTone(value:unknown):string {
  return typeof value==='string' && /^-?\d+$/.test(value) && /[1-9]/.test(value) ? value.startsWith('-')?'tone-negative':'tone-positive' : 'tone-neutral'
}

/** Existing fractional return difference displayed as percent notation; arithmetic remains strategy minus reference. */
export function signedDifference(value:unknown,language:string):string {
  return typeof value!=='number'||!Number.isFinite(value)?'—':new Intl.NumberFormat(language,{minimumFractionDigits:2,maximumFractionDigits:2,signDisplay:'exceptZero'}).format(value===0?0:value*100).replace(/^-/,'−')+'%'
}
