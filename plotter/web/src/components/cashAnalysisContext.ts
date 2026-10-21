import type {CashPerformanceLink} from '../api'

export const CASH_NATIVE_KEYS = ['total_return','cagr','sharpe','sortino','max_drawdown','calmar','annualized_std','std'] as const

export function validCashPerformanceContext(detail:any,overview:any,runId:string,candidateId:string):boolean {
  const link=detail?.cash_performance_link as CashPerformanceLink | undefined
  if(!link?.available || link.schema_version!=='cash_performance_link.v1' || link.status!=='verified' || link.reason!==null
    || detail.result_type!=='cash_ledger_only' || detail.performance_claims!==false || link.result_type!=='cash_spot'
    || link.run_id!==runId || detail.run_id!==runId || overview?.run_id!==runId || overview.result_type!=='cash_spot'
    || link.candidate_id!==candidateId || detail.backtest_id!==candidateId || !link.currency || !Number.isInteger(link.money_scale)
    || link.money_scale<0 || link.money_scale>18 || !Number.isSafeInteger(link.curve_row_count) || link.curve_row_count<1)return false
  const metadata=overview.candidate_metadata?.[candidateId]
  const same=['native_result_hash','request_hash','source_bundle_id','source_content_hash','currency','money_scale','performance_source_hash','curve_source_hash','curve_row_count'] as const
  if(!metadata || metadata.result_type!=='cash_spot' || !same.every(k=>metadata[k]===link[k])
    || !['native_result_hash','request_hash','source_content_hash'].every(k=>typeof (link as any)[k]==='string'&&/^[a-f0-9]{64}$/.test((link as any)[k]))
    || ![link.performance_source_hash,link.curve_source_hash].every(v=>/^sha256:[a-f0-9]{64}$/.test(v))
    || !['native_result_hash','request_hash','source_bundle_id','source_content_hash'].every(k=>detail[k]===(link as any)[k])
    || !Array.isArray(overview.source_hashes) || !overview.source_hashes.includes(link.native_result_hash))return false
  const rows=Array.isArray(overview.rows)?overview.rows.filter((r:any)=>r.backtest_id===candidateId):[]
  return rows.length===1 && CASH_NATIVE_KEYS.every(k=>Object.prototype.hasOwnProperty.call(rows[0],k) && (rows[0][k]===null || typeof rows[0][k]==='number' && Number.isFinite(rows[0][k])))
}

export function validCashLedgerAnalysisContext(detail:any,runId:string,candidateId:string):boolean {
  return Boolean(detail?.schema_version==='cash_ledger_detail.v1' && detail.contract_id==='lo2cin4bt.cash-ledger-only-detail.v1'
    && detail.result_type==='cash_ledger_only' && detail.performance_claims===false && detail.run_id===runId
    && detail.backtest_id===candidateId && detail.candidate_id===candidateId
    && ['native_result_hash','request_hash','source_content_hash'].every(k=>typeof detail[k]==='string' && /^[a-f0-9]{64}$/.test(detail[k]))
    && detail.source_bundle_id==='mdbv3-sha256-'+detail.source_content_hash)
}

export function validCashAnalysisReports(detail:any,overview:any,data:any,runId:string,candidateId:string):boolean {
  if(!validCashLedgerAnalysisContext(detail,runId,candidateId)) return false
  const link=detail.cash_performance_link as CashPerformanceLink|undefined
  const formalValid=validCashPerformanceContext(detail,overview,runId,candidateId)
  if(link?.status==='error' || link?.available && !formalValid) return false
  if(!data || data.schema_version!=='cash_analysis.v1' || data.run_id!==runId || data.candidate_id!==candidateId
    || data.result_type!=='cash_ledger_only' || data.performance_claims!==false
    || !['native_result_hash','request_hash','source_bundle_id','source_content_hash'].every(k=>data[k]===detail[k])) return false
  const hash=(v:unknown)=>typeof v==='string' && /^sha256:[a-f0-9]{64}$/.test(v)
  if(!([['equity','cash_equity_report.v1'],['trade','cash_trade_report.v1']] as const).every(([key,schema])=>{
    const report=data[key]
    if(!report || report.schema_version!==schema || typeof report.available!=='boolean'
      || !Array.isArray(data.source_hashes?.[key]) || !data.source_hashes[key].every(hash)
      || !Array.isArray(data.artifact_source_refs?.[key]) || !data.artifact_source_refs[key].every((v:unknown)=>typeof v==='string' && v.length>0)) return false
    if(report.available===false && !('run_id' in report)) return typeof report.reason==='string' && report.reason.length>0
    return report.run_id===runId && report.candidate_id===candidateId && report.scope==='candidate'
      && typeof report.currency==='string' && report.currency.trim().length>0 && Number.isInteger(report.money_scale) && report.money_scale>=0 && report.money_scale<=18
      && (!formalValid || link?.available && report.currency===link.currency && report.money_scale===link.money_scale)
      && (report.available ? hash(report.source_hash) && data.source_hashes[key].includes(report.source_hash) && data.artifact_source_refs[key].length>0 : typeof report.reason==='string' && report.reason.length>0)
  })) return false
  return formalValid && link?.available ? (!data.equity.available || data.equity.valuation_row_count===link.curve_row_count) : data.equity.available===false
}

