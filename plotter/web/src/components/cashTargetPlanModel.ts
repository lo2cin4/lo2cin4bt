export type CashTargetPlan = {
  session:string; reason:string; targetWeights:Record<string,number>; selections:unknown[]; sourceRows:Record<string,unknown>[]
}

/** Saved planning targets only: neither fills nor reconstructed holdings. */
export function cashTargetPlans(audit:unknown):CashTargetPlan[] {
  if(!Array.isArray(audit))return []
  const grouped=new Map<string,CashTargetPlan>()
  for(const row of audit){
    const weights=row?.target_weights
    if(typeof row?.session!=='string' || !row.session.trim() || !weights || typeof weights!=='object' || Array.isArray(weights))continue
    const entries=Object.entries(weights).sort(([a],[b])=>a.localeCompare(b))
    if(!entries.length || !entries.every(([asset,value])=>asset.trim() && typeof value==='number' && Number.isFinite(value)))continue
    const targetWeights=Object.fromEntries(entries) as Record<string,number>
    const reason=typeof row.reason==='string'?row.reason:''
    const key=JSON.stringify([row.session,reason,entries])
    const plan=grouped.get(key)
    if(plan){plan.sourceRows.push(row);if(row.selection!==undefined && !plan.selections.some(value=>JSON.stringify(value)===JSON.stringify(row.selection)))plan.selections.push(row.selection)}
    else grouped.set(key,{session:row.session,reason,targetWeights,selections:row.selection===undefined?[]:[row.selection],sourceRows:[row]})
  }
  return [...grouped.values()].sort((a,b)=>a.session.localeCompare(b.session))
}

export function cashPlanReason(reason:string,language:string):string {
  if(language!=='zh-Hant')return ({entry:'Entry signal',rebalance:'Scheduled rebalance',rank_completed_close:'Rank after completed close','calendar.year_start':'Start-of-year rebalance',reference_same_session_direction:'Reference signal: set direction',reference_same_session_close_flatten:'Same-session close: flatten'} as Record<string,string>)[reason] || 'Saved adjustment plan'
  return ({entry:'入場訊號',rebalance:'排程再平衡',rank_completed_close:'收盤資料完成後排序','calendar.year_start':'年度開始再平衡',reference_same_session_direction:'參考訊號：設定方向',reference_same_session_close_flatten:'同一交易日收盤：平倉'} as Record<string,string>)[reason] || '保存的調整計畫'
}