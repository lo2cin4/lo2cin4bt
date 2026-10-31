export type ComparisonCandidate = Record<string, unknown> & {backtest_id:string;roles:Record<string,unknown>[];original_rows:Record<string,unknown>[]}
const record=(value:unknown):value is Record<string,unknown>=>Boolean(value && typeof value==='object' && !Array.isArray(value))
export const comparisonNumber=(value:unknown):number|null=>typeof value==='number' && Number.isFinite(value)?value:null

/** One display row per identity; canonical metrics win, all saved roles remain attached. */
export function mergeMatrixCandidates(main:unknown[],shortlist:unknown[]):ComparisonCandidate[]{
  const candidates=new Map<string,ComparisonCandidate>()
  for(const raw of main){
    if(!record(raw)||typeof raw.backtest_id!=='string')continue
    const found=candidates.get(raw.backtest_id)
    if(found)found.original_rows.push(raw)
    else candidates.set(raw.backtest_id,{...raw,backtest_id:raw.backtest_id,roles:[],original_rows:[raw]})
  }
  for(const raw of shortlist){
    if(!record(raw)||typeof raw.backtest_id!=='string')continue
    const found=candidates.get(raw.backtest_id)
    if(found)found.roles.push(raw)
    else candidates.set(raw.backtest_id,{...raw,backtest_id:raw.backtest_id,roles:[raw],original_rows:[]})
  }
  return [...candidates.values()]
}

export function sortMatrixCandidates<T extends Record<string,unknown>>(rows:T[],metric:string,direction:'asc'|'desc'):T[]{
  return [...rows].sort((a,b)=>{
    const left=comparisonNumber(a[metric]),right=comparisonNumber(b[metric])
    if(left===null && right!==null)return 1
    if(right===null && left!==null)return -1
    if(left!==null && right!==null && left!==right)return direction==='desc'?right-left:left-right
    const x=String(a.backtest_id),y=String(b.backtest_id)
    return x<y?-1:x>y?1:0
  })
}

/** Shared visual ruler only, never a financial metric or per-row normalization. */
export function matrixComparisonScale(values:unknown[]){
  const finite=values.map(comparisonNumber).filter((n):n is number=>n!==null)
  const min=Math.min(0,...finite),max=Math.max(0,...finite),span=max-min
  const zero=span?-min/span*100:50
  return {min,max,zero,bar:(value:unknown)=>{
    const n=comparisonNumber(value)
    if(n===null)return null
    return {left:span?(Math.min(0,n)-min)/span*100:zero,width:span?Math.abs(n)/span*100:0}
  }}
}
