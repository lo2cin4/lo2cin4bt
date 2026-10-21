export type CashTargetPlan = {
  session:string; reason:string; targetWeights:Record<string,number>; sourceRows:Record<string,unknown>[]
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
    if(plan)plan.sourceRows.push(row)
    else grouped.set(key,{session:row.session,reason,targetWeights,sourceRows:[row]})
  }
  return [...grouped.values()].sort((a,b)=>a.session.localeCompare(b.session))
}

export function cashPlanReason(reason:string,language:string):string {
  const labels:Record<string,[string,string]>={entry:['入場訊號','Entry'],rebalance:['排程再平衡','Rebalance'],rank_completed_close:['收盤後排序','Rank after close'],'calendar.year_start':['年度開始再平衡','Year-start rebalance'],reference_same_session_direction:['參考訊號方向','Reference direction'],reference_same_session_close_flatten:['同一交易日收盤：平倉','Close: flatten']}
  return labels[reason]?.[language==='zh-Hant'?0:1] || (language==='zh-Hant'?'調整計畫':'Saved plan')
}

/** Uniform representative plans, preserving both endpoints; no target interpolation. */
export function sampleCashTargetPlans(plans:CashTargetPlan[]):CashTargetPlan[] {
  const limit=400
  return plans.length<=limit ? plans : Array.from({length:limit},(_,index)=>plans[Math.round(index*(plans.length-1)/(limit-1))])
}
