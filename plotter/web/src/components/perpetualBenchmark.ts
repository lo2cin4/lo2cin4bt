import type { PerpetualBenchmarkReport, PerpetualDetail, CashPerformanceLink } from '../api'
export type BenchmarkIdentity = {
  result_type:string; result_materialization?:string; run_id?:string; backtest_id?:string
  execution_spec?:PerpetualDetail['execution_spec']; summary?:PerpetualDetail['summary']; cash_performance_link?:CashPerformanceLink
  request_hash?:string; native_result_hash?:string; source_bundle_id?:string; source_content_hash?:string
}

const finite = (v: unknown) => typeof v === 'number' && Number.isFinite(v)
const count = (v: unknown) => Number.isSafeInteger(v) && Number(v) >= 0
const decimal = (v: unknown) => typeof v === 'string' && /^-?\d+$/.test(v)
const hash = (v: unknown) => typeof v === 'string' && /^(?:sha256:)?[a-f0-9]{64}$/.test(v)
const metric = (v: {value:unknown;reason:unknown} | undefined) => v && (finite(v.value) && v.reason === null || v.value === null && typeof v.reason === 'string' && v.reason.length > 0)

/** Presentation contract only: no returns, metric differences or IR calculation. */
export function validBenchmark(report: PerpetualBenchmarkReport | undefined, detail: BenchmarkIdentity, run: string, candidate: string): boolean {
  if (!report || report.schema_version !== 'perpetual_benchmark_report.v1' || report.run_id !== run || report.candidate_id !== candidate || report.market_price_reference_is_tradable !== false || typeof report.available !== 'boolean') return false
  if (!report.available) return typeof report.reason === 'string' && report.reason.length > 0 && Array.isArray(report.display_points) && !report.display_points.length
  const cash=detail.result_type==='cash_ledger_only',link=detail.cash_performance_link
  const a = detail.execution_spec?.account
  const currency=cash && link?.available ? link.currency : a?.identity.base_currency
  const scale=cash && link?.available ? link.money_scale : a?.scales.money_scale
  if(cash && (!link?.available || link.run_id!==run || link.candidate_id!==candidate || detail.run_id!==run || detail.backtest_id!==candidate
    || report.primary_result_hash!==link.native_result_hash || report.primary_request_hash!==link.request_hash
    || report.source_content_hash!==link.source_content_hash || report.source_bundle_id!==link.source_bundle_id
    || ['request_hash','native_result_hash','source_bundle_id','source_content_hash'].some(k=>detail[k as keyof BenchmarkIdentity]!==link[k as keyof typeof link])))return false
  if (report.benchmark_kind !== 'tradable_buy_and_hold_account' || report.benchmark_candidate_id === candidate || !report.benchmark_candidate_id
    || ![report.relation_hash,report.primary_request_hash,report.benchmark_request_hash,report.primary_result_hash,report.benchmark_result_hash,report.source_content_hash].every(hash)
    || report.primary_request_hash === report.benchmark_request_hash || report.source_bundle_id !== 'mdbv3-sha256-'+report.source_content_hash
    || !cash && report.primary_request_hash !== detail.summary?.display_timing?.request_hash
    || !currency || report.pair_contract?.currency !== currency || report.pair_contract.money_scale !== scale
    || report.pair_contract.valuation_alignment !== 'complete_one_for_one_no_interpolation'
    || !count(report.valuation_count) || report.valuation_count < 1 || !count(report.display_points_omitted_count)) return false
  if (!['total_return','cagr','sharpe','calmar'].every(k=>metric(report.benchmark_metrics?.[k as keyof typeof report.benchmark_metrics]))) return false
  const ir=report.information_ratio, ex=report.excess
  if (!metric(ir) || ir.frequency !== 'per_valuation_observation' || ir.annualized !== false || ir.return_count !== report.valuation_count-1
    || ![ir.active_return_mean,ir.active_return_sample_std].every(v=>v===null || finite(v))
    || !ex || ex.unit !== 'fraction_difference' || ex.percentage_point_display_multiplier !== 100 || ![ex.total_return,ex.cagr].every(v=>finite(v) || v===null && typeof ex.reason==='string')) return false
  const points=report.display_points
  if (!Array.isArray(points) || !points.length || points.length>2000 || points.length+report.display_points_omitted_count!==report.valuation_count
    || points[0].row_index!==0 || points[points.length-1]?.row_index!==report.valuation_count-1) return false
  return points.every((p,i)=>count(p.row_index) && p.row_index<report.valuation_count && decimal(p.observation_time_ns)
    && typeof p.session_label==='string' && decimal(p.primary_equity_atoms) && decimal(p.benchmark_equity_atoms)
    && finite(Number(p.primary_equity_atoms)) && finite(Number(p.benchmark_equity_atoms))
    && (!i || p.row_index>points[i-1].row_index && BigInt(p.observation_time_ns)>=BigInt(points[i-1].observation_time_ns)))
}
