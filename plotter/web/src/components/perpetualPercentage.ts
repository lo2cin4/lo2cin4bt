import type {AccountPercentageAnalysis,AccountTradeReport} from '../api'

/** Light display guard; the backend owns financial and committed-source validation. */
export function percentageAnalysis(report?:AccountTradeReport,verifiedSourceHashes?:string[]):AccountPercentageAnalysis {
  const p=report?.percentage_analysis
  if(!p)return {available:false,reason:'opening_evidence_not_generated'}
  if(p.available===false)return typeof p.reason==='string' && p.reason ? p : {available:false,reason:'percentage_shape_invalid'}
  const finite=(n:unknown):n is number=>typeof n==='number' && Number.isFinite(n)
  const count=(n:unknown)=>typeof n==='number' && Number.isSafeInteger(n) && n>=0
  const hash=(s:unknown)=>typeof s==='string' && /^sha256:[a-f0-9]{64}$/.test(s)
  const cash=report?.schema_version==='cash_trade_report.v1'
  const sourceValid=cash
    ? p.definition==='cash_cycle_native_net_over_opening_gross_consideration.v1' && p.source_hashes && 'financial' in p.source_hashes
      && p.source_hashes.fills===report.source_hash && Array.isArray(verifiedSourceHashes)
      && [p.source_hashes.cycles,p.source_hashes.fills,p.source_hashes.financial].every(s=>hash(s)&&verifiedSourceHashes.includes(s))
    : report?.schema_version==='perpetual_trade_report.v1' && p.definition==='cycle_net_including_fees_funding_over_opening_notional.v1'
      && p.source_hashes && 'journal' in p.source_hashes && [p.source_hashes.cycles,p.source_hashes.fills,p.source_hashes.journal].every(hash)
  if(p.available!==true || !sourceValid
    || p.reason!==null || !p.source_hashes || p.source_hashes.cycles!==report?.source_hash
    || (cash && (!('mean_net_fraction' in p) || !(p.mean_net_fraction===null || finite(p.mean_net_fraction)) || p.mean_net_fraction!==report?.cycle_metrics?.mean_net_cycle_return_fraction.value))
    || !count(p.completed_count) || p.completed_count!==report?.statistics?.completed_count
    || !count(p.cycle_row_count) || p.cycle_row_count!==report.cycle_row_count || !count(p.fill_row_count)
    || !(p.mean_winning_fraction===null || finite(p.mean_winning_fraction)&&p.mean_winning_fraction>0)
    || !(p.mean_losing_fraction===null || finite(p.mean_losing_fraction)&&p.mean_losing_fraction<0)
    || !Array.isArray(p.histogram) || p.histogram.length>20
    || !p.histogram.every(b=>b && finite(b.lower_fraction)&&finite(b.upper_fraction)&&b.lower_fraction<=b.upper_fraction&&count(b.count))
    || p.histogram.reduce((n,b)=>n+b.count,0)!==p.completed_count
    || !Array.isArray(p.audit_samples) || p.audit_samples.length>20
    || !p.audit_samples.every(sample=>sample && typeof sample.cycle_id==='string' && typeof sample.exit_time_ns==='string' && /^-?\d+$/.test(sample.exit_time_ns)
      && typeof sample.opening_notional_atoms==='string' && /^\d+$/.test(sample.opening_notional_atoms) && BigInt(sample.opening_notional_atoms)>0n && typeof sample.net_realized_atoms==='string' && /^-?\d+$/.test(sample.net_realized_atoms) && finite(sample.net_return_fraction)
      && (!cash || 'instrument' in sample && typeof sample.instrument==='string' && sample.instrument.length>0))
    || !p.acf || typeof p.acf.available!=='boolean'
    || (p.acf.available ? p.completed_count<5 || !finite(p.acf.reference_band) || p.acf.reference_band<=0
      || !Array.isArray(p.acf.points) || p.acf.points.length>10 || !p.acf.points.length
      || !p.acf.points.every((point,i)=>point && point.lag===i+1 && finite(point.correlation)&&Math.abs(point.correlation)<=1)
      : typeof p.acf.reason!=='string' || !p.acf.reason))return {available:false,reason:'percentage_shape_invalid'}
  return p
}

export function percentageReason(reason:string,language:'en'|'zh-Hant') {
  const messages:Record<string,[string,string]>={
    cash_opening_field_missing:["缺少已保存開倉欄位。","saved opening fields are missing."],
    cash_opening_population_missing:["缺少完整開倉成交紀錄。","Complete opening-fill records are missing."],
    cash_opening_gross_unavailable:['沒有可核驗的正開倉成交毛額。','No verified positive opening gross consideration.'],
    cash_position_transition_unattested:['持倉變動缺少完整核驗來源。','Position transition evidence is incomplete.'],
    cash_terminal_position_unattested:['這筆交易結束時的持倉未通過核對。','The position at the end of the trade failed verification.'],
    cash_cross_zero_fill_unsupported:['不支援單筆跨零持倉轉換。','A fill crossing zero is unsupported.'],
    cash_unsupported_scale:["這份數值的換算格式尚未支援。","This number conversion format is not supported."],
    cash_gross_precision_or_overflow:['成交毛額精度或範圍不可用。','Gross consideration precision or range is unavailable.'],
    cash_opening_gross_overflow:['開倉成交毛額超過分析範圍。','Opening gross exceeds the report range.'],
    cycle_metric_not_generated_or_invalid:['交易統計未提供或未通過核對。','Trade statistics are missing or could not be verified.'],
    opening_evidence_not_generated:['未提供正式開倉部分來源。','Formal opening-part evidence was not provided.'],
    opening_evidence_unavailable:['開倉部分的成交或封存帳本來源缺失，或未通過核對。','Opening fills or sealed journal evidence is missing or failed verification.'],
    percentage_input_budget_exceeded:['保存來源超過分析讀取上限。','Saved evidence exceeds the analysis input limit.'],
    percentage_shape_invalid:["交易報酬資料未通過核對。","Trade-return data failed verification."],
    fewer_than_five_completed_cycles:['少於五筆已平倉交易。','Fewer than five completed trades.'],
    zero_variance:['全量交易報酬沒有變異。','The full trade-return sequence has zero variance.'],
    no_completed_cycles:['沒有已平倉交易。','No completed trades.'],
  }
  return (messages[reason]??['開倉資料或相關數量未通過核對。','Opening data or related quantities failed verification.'])[language==='zh-Hant'?0:1]
}
