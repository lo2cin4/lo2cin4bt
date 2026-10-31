import type {CashFinancialDetailPayload,CashValuationDetailPayload} from '../api'

export type MatrixDetailRow = {stream:string;row:Record<string,unknown>}
type CashSection = {id:'cash_financial_events'|'cash_valuation';rows:MatrixDetailRow[]|null;total:string|number|null;hasMore:boolean|null;reason:string|null;metadata:unknown}
type DetailView = {kind:'empty'|'summary'|'unavailable';reason?:string} | {kind:'legacy';payload:Record<string,any>;audit:MatrixDetailRow[];timeline:MatrixDetailRow[]} | {kind:'cash';candidateId:string;sections:CashSection[]}
const object=(value:unknown):value is Record<string,any>=>Boolean(value && typeof value==='object' && !Array.isArray(value))
const records=(stream:string,rows:unknown[]):MatrixDetailRow[]=>rows.filter(object).map(row=>({stream,row}))

/** Display adapter only. No missing contract is converted into an empty verified report. */
export function matrixCandidateDetail(value:unknown,runId:string,candidateId:string):DetailView {
  if(value===undefined || value===null)return {kind:'empty'}
  if(!object(value) || value.run_id!==runId || value.candidate_id!==candidateId)return {kind:'unavailable',reason:'candidate_identity_mismatch'}
  if(value.status==='summary_available' && ['candidate_detail_artifact.v1','candidate_detail_api.v1'].includes(value.schema_version))return {kind:'summary'}
  if(value.schema_version==='cash_ledger_detail.v1' && ['cash_spot','cash_ledger_only'].includes(value.result_type)){
    const sections:CashSection[]=[]
    for(const id of ['cash_financial_events','cash_valuation'] as const){
      const source=value[id]
      if(!object(source) || source.run_id!==runId || source.candidate_id!==candidateId){sections.push({id,rows:null,total:null,hasMore:null,reason:'section_unavailable_or_mismatched',metadata:source??null});continue}
      if(id==='cash_financial_events'){
        const page=source as CashFinancialDetailPayload
        const valid=page.schema_version==='cash_financial_detail.v1' && page.detail_availability==='full' && object(page.rows) && ['orders','fills','marks'].every(key=>Array.isArray(page.rows[key as keyof typeof page.rows]))
        sections.push({id,rows:valid?(['orders','fills','marks'] as const).flatMap(key=>records(key,page.rows[key])):null,total:page.retention?.event_count??null,hasMore:typeof page.pagination?.has_next==='boolean'?page.pagination.has_next:null,reason:valid?null:page.unavailable_reason||'financial_page_not_available',metadata:{schema_version:page.schema_version,detail_availability:page.detail_availability,retention:page.retention,pagination:page.pagination,family_availability:page.family_availability}})
      }else{
        const page=source as CashValuationDetailPayload
        const valid=page.schema_version==='cash_valuation_detail.v1' && page.status==='available' && Array.isArray(page.rows)
        sections.push({id,rows:valid?records('valuation',page.rows):null,total:page.pagination?.total_count??null,hasMore:typeof page.pagination?.has_more==='boolean'?page.pagination.has_more:null,reason:valid?null:page.unavailable_reason||'valuation_page_not_available',metadata:{schema_version:page.schema_version,status:page.status,window_start:page.window_start,window_end:page.window_end,artifact:page.artifact,pagination:page.pagination}})
      }
    }
    return {kind:'cash',candidateId,sections}
  }
  if(value.schema_version==='candidate_detail_api.v1' && value.status==='available' && object(value.bar_time_audit) && object(value.timeline)){
    const auditGroups=['mappings','terminal_decisions'],timeGroups=['events','daily_events','risk_gate_events','settlement_events']
    if(!auditGroups.some(key=>Array.isArray(value.bar_time_audit[key])) || !timeGroups.some(key=>Array.isArray(value.timeline[key])))return {kind:'unavailable',reason:'legacy_detail_sections_missing'}
    return {kind:'legacy',payload:value,audit:auditGroups.flatMap(key=>Array.isArray(value.bar_time_audit[key])?records(key,value.bar_time_audit[key]):[]),timeline:timeGroups.flatMap(key=>Array.isArray(value.timeline[key])?records(key,value.timeline[key]):[])}
  }
  return {kind:'unavailable',reason:typeof value.reason==='string'?value.reason:'unsupported_candidate_detail_contract'}
}
