// Display bindings only. Report identity is verified by the caller; Rust owns the values.
export type SummaryValue = {value:number|null;reason:string|null}
const missing=(reason='formal_value_unavailable'):SummaryValue=>({value:null,reason})
export function summaryMetric(report:any,field:string):SummaryValue {
  if(!report?.available)return missing(report?.reason)
  const value=report.statistics?.[field]
  return typeof value==='number' && Number.isFinite(value)
    ? {value,reason:null}:missing(report.statistics?.[field+'_reason'])
}
export function summaryExposure(report:any):SummaryValue {
  const e=report?.exposure
  return report?.available && e?.available && e.unit==='fraction'
    && e.definition==='clipped_union_held_duration_over_scored_observation_duration.v1'
    && e.reason===null && typeof e.value==='number' && Number.isFinite(e.value) && e.value>=0 && e.value<=1
    ? {value:e.value,reason:null}:missing(e?.reason)
}
export function summaryMeanReturn(report:any,percentageVerified:boolean):SummaryValue {
  const m=report?.cycle_metrics?.mean_net_cycle_return_fraction,count=report?.statistics?.completed_count
  if(!report?.available || !percentageVerified)return missing('percentage_shape_invalid')
  if(count===0)return missing('no_completed_cycles')
  return Number.isSafeInteger(count) && count>0 && report.cycle_metrics.sample_count===count
    && m?.denominator===count && m.unit==='fraction' && m.reason===null
    && typeof m.value==='number' && Number.isFinite(m.value)
    ? {value:m.value,reason:null}:missing(m?.reason)
}
export function publishedRanking(payload:any,category:string):string[] {
  const ids=new Set((payload?.rows||[]).map((row:any)=>row.backtest_id))
  return (payload?.categories?.[category]||[]).filter((id:string)=>ids.has(id))
}
// Apply the display limit only after sorting the complete filtered population.
export function compareOverviewObjective(left:any,right:any,key:string,direction:'asc'|'desc'='desc'):number {
  const value=(row:any)=>typeof row[key]==='number' && Number.isFinite(row[key])?row[key]:null
  const lv=value(left),rv=value(right)
  if((lv===null)!==(rv===null))return lv===null?1:-1
  if(lv!==null && rv!==null && lv!==rv)return direction==='asc'?lv-rv:rv-lv
  return String(left.label).localeCompare(String(right.label)) || String(left.backtest_id).localeCompare(String(right.backtest_id))
}
export function overviewRankedRows(rows:any[],key:string,direction:'asc'|'desc',loadAll:boolean):any[] {
  const sorted=[...rows].sort((left,right)=>compareOverviewObjective(left,right,key,direction))
  return loadAll?sorted:sorted.slice(0,10)
}
export function summaryDisplay(metric:SummaryValue,percent:boolean,language:'en'|'zh-Hant',reasonText:(reason:string,language:'en'|'zh-Hant')=>string):string {
  if(metric.value!==null)return (metric.value*(percent?100:1)).toFixed(2)+(percent?'%':'')
  return (language==='zh-Hant'?'未提供：':'Unavailable: ')+(metric.reason==='no_negative_drawdown'
    ? language==='zh-Hant'?'沒有回撤。':'No drawdown.':reasonText(metric.reason||'',language))
}
