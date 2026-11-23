export type CashTargetPlan = {
  session:string; preparedAt:string; reason:string; targetWeights:Record<string,number>; sourceRows:Record<string,unknown>[]
}

function planTime(value:unknown):string {
  return typeof value==='string' && /^-?\d{1,19}$/.test(value) && BigInt.asIntN(64,BigInt(value))===BigInt(value)?value:''
}

export function cashPlanTime(value:string,full=false):string {
  if(!value)return ''
  const ns=BigInt(value), fractionNs=(ns%1000000000n+1000000000n)%1000000000n
  const iso=new Date(Number((ns-fractionNs)/1000000n)).toISOString(), fraction=fractionNs.toString().padStart(9,'0').replace(/0+$/,'')
  return (full?iso.slice(0,10)+' ':'')+iso.slice(11,16)+(iso.slice(17,19)!=='00'||fraction?':'+iso.slice(17,19)+(fraction?'.'+fraction:''):'')+' UTC'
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
    const preparedAt=planTime(row.prepared_at)
    const key=JSON.stringify([row.session,preparedAt,reason,entries])
    const plan=grouped.get(key)
    if(plan)plan.sourceRows.push(row)
    else grouped.set(key,{session:row.session,preparedAt,reason,targetWeights,sourceRows:[row]})
  }
  return [...grouped.values()].sort((a,b)=>a.session.localeCompare(b.session) || (a.preparedAt&&b.preparedAt?Number(BigInt(a.preparedAt)-BigInt(b.preparedAt)):Number(!a.preparedAt)-Number(!b.preparedAt)))
}

export function cashPlanReason(reason:string,language:string):string {
  const labels:Record<string,[string,string]>={entry:['入場訊號','Entry'],rebalance:['排程再平衡','Rebalance'],rank_completed_close:['收盤後排序','Rank after close'],'calendar.year_start':['年度開始再平衡','Year-start rebalance'],reference_same_session_direction:['參考訊號方向','Reference direction'],reference_same_session_close_flatten:['同一交易日收盤：平倉','Close: flatten']}
  return labels[reason]?.[language==='zh-Hant'?0:1] || (language==='zh-Hant'?'調整計畫':'Saved plan')
}

/** Uniform representative plans, preserving both endpoints; no target interpolation. */
export function sampleCashTargetPlans(plans:CashTargetPlan[],limit=400):CashTargetPlan[] {
  return plans.length<=limit ? plans : Array.from({length:limit},(_,index)=>plans[Math.round(index*(plans.length-1)/(limit-1))])
}

/** One bar category per saved plan; absent weights stay absent. */
export function cashTargetPlanTraces(plans:CashTargetPlan[],language='en') {
  const assets=[...new Set(plans.flatMap(plan=>Object.keys(plan.targetWeights)))].sort()
  const x=plans.map((_,index)=>index)
  const customdata=plans.map(plan=>[plan.session,cashPlanReason(plan.reason,language),cashPlanTime(plan.preparedAt,true)])
  return assets.map(name=>({
    type:'bar' as const, name, x, customdata,
    y:plans.map(plan=>plan.targetWeights[name]??null),
    hovertemplate:'%{customdata[0]}<br>%{customdata[2]}<br>%{customdata[1]}<br>%{fullData.name}: %{y:.2%}<extra></extra>',
  }))
}
