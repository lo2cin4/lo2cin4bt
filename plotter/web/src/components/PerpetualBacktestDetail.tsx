import { DrawdownChart, DrawdownSummary, MonthlyReturnHeatmap, TradeSummary } from './BacktestAnalysisVisuals'
import {metricTone,pnlTone,signedDifference} from './metricPresentation'
import { useEffect, useMemo, useState, type ReactNode } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { api, AppApiError, type AccountEquityReport, type AccountTradeReport, type PerpetualBenchmarkReport, type PerpetualTradeReport, type PerpetualEquityReport, type PerpetualCycleQuery, type PerpetualDetail, type PerpetualPriceMarker, type PerpetualScales, type PerpetualSection } from '../api'

import { SectionCard } from './SectionCard'
import { InfoHint } from './InfoHint'
import { Plot } from './LazyPlot'
import { makeChartLayout, plotConfig } from '../chartTheme'
import { TradeMarkerInfoPanel } from './TradeMarkerInfoPanel'
import { SelectedReplayButton } from './SelectedReplayButton'
import { PerpetualTradeAnalysisCharts } from './PerpetualTradeAnalysisCharts'
import { PerpetualPercentageAnalysis } from './PerpetualPercentageAnalysis'
import { percentageAnalysis, percentageReason } from './perpetualPercentage'
import { displayDecimal, shortTrackingId, ledgerValueLabel } from './resultPresentation'
import { TrackingId } from './TrackingId'
import { SummaryCards, nativeNumber, useNativeBenchmark, pairedAccountTraces, exactPerpetualAmount } from './AccountBenchmark'
export { exactPerpetualAmount } from './AccountBenchmark'
import { useAppStore } from '../store'
import { escapePlotlyText } from '../frontendTruth.js'
import { BenchmarkToggleButton } from './BenchmarkToggleButton'

function labelHelp(label: string, body: string) {
  return <>{label} <InfoHint label={label} body={body} /></>
}

function NativeCycleMetrics({report,language,account}:{report:AccountTradeReport;language:'en'|'zh-Hant';account:{identity:{base_currency:string};scales:{money_scale:number}}}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en,m=report.cycle_metrics,stats=report.statistics!
  const valid=m && m.population==='all_completed_native_cycles_excluding_open_cycles' && m.sample_count===stats.completed_count
  const values=([['completed_cycle_win_fraction',text('已平倉交易勝率','Completed-trade win rate')],['mean_net_cycle_return_fraction',text('平均已平倉交易淨報酬','Mean completed-trade net return')]] as const).map(([key,label])=>{
    const v=m?.[key],ok=valid && v && v.denominator===m.sample_count && (v.value===null && typeof v.reason==='string' || typeof v.value==='number' && Number.isFinite(v.value) && v.reason===null)
    return {key,label:labelHelp(label,text('只計已平倉交易，不含未平倉交易。平均報酬使用每筆交易的淨報酬。','Completed trades only, excluding open trades; mean return uses each completed trade’s net return.')+' '+text(`已平倉樣本：${valid?m.sample_count:'—'} 筆。`,`Completed-trade sample: ${valid?m.sample_count:'—'}.`)),value:ok && v.value!==null ? nativeNumber(v.value,language,'percent') : '—',title:v?.value == null ? String(v?.reason || '') : String(v.value),tone:ok?metricTone(key,v.value):'tone-neutral'}
  })
  return <div data-testid="native-cycle-metrics" style={{display:'contents'}}><TradeSummary fullWidth basis={<>{text('已平倉','Closed')} <strong data-testid="trade-report-completed_count">{stats.completed_count}</strong> · {text('未平倉','Open')} <strong data-testid="trade-report-open_count">{stats.open_count}</strong></>} items={[
    ...values,{key:'profit_factor',testId:'trade-report-profit-factor',label:labelHelp(text('獲利因子','Profit factor'),text('盈利合計除以虧損合計的絕對值；沒有可用分母時不提供。','Total profits divided by the absolute total losses; unavailable without a valid denominator.')),value:stats.profit_factor === null ? text('未提供','Not provided') : stats.profit_factor.toFixed(2)},
    {key:'closed_pnl',label:text('已平倉淨損益','Closed net PnL'),value:<ReportMoneyValue value={stats.completed_net_realized_atoms} scale={account.scales.money_scale} currency={account.identity.base_currency} testId="trade-report-completed_net_realized_atoms" tone={pnlTone(stats.completed_net_realized_atoms)} prominent />},
  ]} /></div>
}

function NativeStreaks({report,language}:{report:AccountTradeReport;language:'en'|'zh-Hant'}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en,s=report.streaks
  const valid=s?.available && s.reason===null && s.method==='closed_cycle_net_realized_streaks.v1'
    && s.population==='all_completed_native_cycles_excluding_open_cycles' && s.sample_count===report.statistics?.completed_count
    && s.source_hash===report.source_hash && [s.max_consecutive_wins,s.max_consecutive_losses].every(v=>typeof v==='number' && Number.isSafeInteger(v) && v>=0 && v<=s.sample_count)
  const help=text('按回測平倉先後計連續賺／蝕最長筆數，已計帳本成本，未平倉不計，打和中斷。','Longest run of profitable or losing trades in backtest close order, including ledger costs. Open trades are excluded; breakeven trades break a streak.')+' '+(s?.reason==='chronology_tie_order_unavailable'?text('同時平倉缺先後次序。','Simultaneous closes lack an attested order.'):s?.reason?text('未提供可核對的平倉次序。','Verified close ordering is unavailable.'):'')
  return <div data-testid="native-trade-streaks"><SummaryCards items={([
    ['max_consecutive_wins',text('最長連勝（筆）','Longest winning streak (trades)')],
    ['max_consecutive_losses',text('最長連敗（筆）','Longest losing streak (trades)')],
  ] as const).map(([key,label])=>[labelHelp(label,help),valid?String(s![key]):'—',valid?String(s![key]):text('平倉次序未能核對。','Close ordering could not be verified.'),'tone-neutral'])}/></div>
}

function NativeObservationRisk({report,language,cash=false}:{report:AccountEquityReport;language:'en'|'zh-Hant';cash?:boolean}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en,r=report.observation_risk,e=report.exposure
  const valid=r && Number.isSafeInteger(r.sample_count) && r.sample_count>0 && r.sample_count===report.valuation_row_count-1 && r.available && r.annualized===false
    && r.frequency==='adjacent_saved_account_valuations' && r.method==='adjacent_saved_valuations_nearest_rank_p05_and_mean_lowest_ceil_0.05N.v2'
    && r.tail_sample_count===Math.ceil(r.sample_count/20) && [r.signed_return_p05,r.worst_05_mean_return].every(v=>typeof v==='number' && Number.isFinite(v))
  const unavailable = r?.reason==='non_positive_return_denominator' ? text('暫無數字：部分期初淨值為零或負數，不能計算升跌比例。','Unavailable: some starting equity values are zero or negative, so their percentage changes cannot be calculated.')
    : r?.reason==='fewer_than_two_valuations' ? text('暫無數字：至少需要兩筆資產快照。','Unavailable: at least two asset snapshots are required.')
    : text('暫無數字：已保存淨值或計算方式未通過核對。','Unavailable: saved asset snapshots or the calculation method could not be verified.')
  const exposureValid=e?.available && e.reason===null && e.definition==='clipped_union_held_duration_over_scored_observation_duration.v1'
    && e.unit==='fraction' && typeof e.value==='number' && Number.isFinite(e.value) && e.value>=0 && e.value<=1
    && typeof e.held_duration_ns==='string' && /^\d+$/.test(e.held_duration_ns)
    && typeof e.scored_duration_ns==='string' && /^\d+$/.test(e.scored_duration_ns)
    && BigInt(e.scored_duration_ns)>0n && BigInt(e.held_duration_ns)<=BigInt(e.scored_duration_ns)
  const exposureMissing=e?.reason==='zero_scored_duration'?text('評分期間長度為零，暫不提供。','Unavailable: the scoring period has zero duration.')
    : e?.reason?.includes('budget')?text('持倉區間資料超出讀取上限，暫不提供。','Unavailable: position intervals exceed the read limit.')
    : text('持倉區間或評分期間未能核對，暫不提供。','Unavailable: position intervals or scoring bounds could not be verified.')
  const restored=valid && r.distribution_method==='saved_account_return_population_moments_and_nearest_rank_p01.v1'
  const p01Valid=restored && r.tail_01_sample_count===Math.ceil(r.sample_count/100) && [r.signed_return_p01,r.worst_01_mean_return].every(v=>typeof v==='number' && Number.isFinite(v))
  const tails:Array<[string,number|null]>=[
    [text('較差 5% 的分界','Lower 5% cutoff'),valid?r.signed_return_p05:null],
    [text('較差 5% 的平均','Lower 5% average'),valid?r.worst_05_mean_return:null],
    [text('較差 1% 的分界','Lower 1% cutoff'),p01Valid?r.signed_return_p01!:null],
    [text('較差 1% 的平均','Lower 1% average'),p01Valid?r.worst_01_mean_return!:null],
  ]
  const tailExtent=Math.max(0,...tails.map(([,value])=>value===null?0:Math.abs(value)))
  return <div data-testid="native-observation-risk">
    {valid ? <div className="tail-risk-visual">{tails.map(([label,value])=><div className="tail-risk-row" key={label}><span>{labelHelp(label,text('每次相鄰已保存帳戶淨值變動；分界採向上取整的最近秩，平均取同一較差尾部樣本。1%與5%共用比例尺；不年化、不是每日VaR或未來預測。','Adjacent saved account equity changes; cutoff uses nearest rank rounded up, and the mean uses the same lower-tail observations. 1% and5% share one scale, not annualized, daily VaR or a forecast.')+' '+(value===null?r?.reason??'restored_statistics_not_generated':''))}</span><span className="tail-risk-track" aria-hidden="true"><i className={metricTone('avg_trade_return',value)} style={{width:(tailExtent && value!==null?Math.abs(value)/tailExtent*100:0)+'%'}} /></span><strong className={`metric-value ${metricTone('avg_trade_return',value)}`} title={value===null?r?.reason??'restored_statistics_not_generated':String(value)}>{signedDifference(value,language)}</strong></div>)}</div> : <p data-testid="observation-risk-unavailable" title={r?.reason ?? undefined}>{unavailable}</p>}
    <div data-testid="native-return-moments"><SummaryCards items={([
      ['skewness',text('偏度','Skewness')],['excess_kurtosis',text('超額峰度','Excess kurtosis')],
    ] as const).map(([key,label])=>[labelHelp(label,(key==='skewness'?text('用來看極端變動偏向哪一邊；正數偏向大升，負數偏向大跌。按每次資產快照的升跌計算。','Shows which side has more extreme changes: positive for large rises, negative for large falls. Based on changes between asset snapshots.'):text('數值越高，結果越容易受少數極端升跌影響；零是常態分布的參考值。按資產快照變動計算。','Higher values indicate more influence from a few extreme rises or falls; zero is the normal-distribution reference. Based on asset snapshot changes.'))+' '+(r?.moments_reason==='zero_return_volatility'?text('這批快照沒有升跌變化，暫不提供。','These snapshots have no return variation; unavailable.'):r?.moments_reason?text('可核對的快照變動不足，暫不提供。','Insufficient verified snapshot changes; unavailable.'):'')),restored?nativeNumber(r[key],language):'—',typeof r?.[key]==='number'?String(r[key]):text('這批快照暫不提供此值。','Unavailable for these snapshots.'),'tone-neutral'])}/></div>
    <div className="exposure-diagram">
      <div className="exposure-heading">{labelHelp(text('持倉時間比例','Time in market'),text('回測期間內至少持有一項資產的實際時間比例；隔夜和休市也計，多項同時持倉只算一次。','Fraction of elapsed backtest time with at least one position held; includes overnight and market closures, with overlapping positions counted once.'))}<strong data-testid="native-time-in-market" title={exposureValid?`${e.held_duration_ns} / ${e.scored_duration_ns} ns`:e?.reason ?? undefined}>{exposureValid?(e.value!*100).toFixed(2)+'%':'—'}</strong></div>
      {exposureValid ? <><div className="exposure-track" role="img" aria-label={text('有倉／空倉時間','Time with / without positions')+': '+(e.value!*100).toFixed(2)+'% / '+((1-e.value!)*100).toFixed(2)+'%'}><span style={{width:e.value!*100+'%'}} /></div><div className="exposure-legend"><span>{text('有倉','With positions')}</span><span>{text('空倉','Without positions')}</span></div></> : <p className="muted" data-testid="exposure-unavailable">{exposureMissing}</p>}
    </div>


  </div>
}

function TimingSummary({timing,language}: {timing:PerpetualDetail['summary']['display_timing'];language:'en'|'zh-Hant'}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const items:Array<[ReactNode,string]>=[]
  if(timing?.requested_start && timing.requested_end)items.push([text('設定期間','Requested range'),timing.requested_start+' → '+timing.requested_end])
  if(timing?.effective_score_start && timing.effective_score_end)items.push([labelHelp(text('績效計算期間','Performance calculation period'),text('用於評估策略的期間，只顯示保存結果已核驗的邊界。','The evaluation period, shown only with verified saved boundaries.')),timing.effective_score_start+' → '+timing.effective_score_end])
  if(timing?.first_ready_timestamp)items.push([text('首次策略就緒','First strategy readiness'),timing.first_ready_timestamp])
  if(timing?.first_order_timestamp)items.push([text('首次訂單（UTC）','First order (UTC)'),timing.first_order_timestamp])
  if(timing?.first_fill_timestamp)items.push([text('首次成交（UTC）','First fill (UTC)'),timing.first_fill_timestamp])
  return <div data-testid="perpetual-timing">
    {!timing?.effective_score_start || !timing.effective_score_end ? <p className="result-status-note" data-testid="score-context-status">{text('這份保存結果沒有完整評分期間。','This saved candidate does not retain complete formal scoring-time evidence.')}</p>:null}
    {items.length?<SummaryCards wide items={items.map(([label,value])=>[label,value.replace(/^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2})(?::\d{2}(?:\.\d+)?)?(?:Z|\+00:00)$/,'$1 $2 UTC'),value])}/>:null}

  </div>
}

export function meanPerpetualAmount(atoms: unknown, denominator: unknown, scale: number): string {
  if (typeof atoms !== 'string' || !/^-?\d+$/.test(atoms) || typeof denominator !== 'number' || !Number.isSafeInteger(denominator) || denominator <= 0 || !Number.isInteger(scale) || scale < 0 || scale > 18) return '—'
  const numerator = BigInt(atoms) * 100n
  const divisor = BigInt(denominator) * 10n ** BigInt(scale)
  const absolute = numerator < 0n ? -numerator : numerator
  const cents = absolute / divisor + (absolute % divisor * 2n >= divisor ? 1n : 0n)
  return (numerator < 0n && cents !== 0n ? '-' : '') + (cents / 100n).toString() + '.' + (cents % 100n).toString().padStart(2, '0')
}

function rowValue(key: string, value: unknown, scales: PerpetualScales): string {
  if (key.endsWith('_ns') && typeof value === 'string' && /^-?\d+$/.test(value)) {
    try {
      const ns = BigInt(value)
      let seconds = ns / 1000000000n
      let fraction = ns % 1000000000n
      if (fraction < 0n) { seconds -= 1n; fraction += 1000000000n }
      return new Date(Number(seconds * 1000n)).toISOString().slice(0, 19) + '.' + fraction.toString().padStart(9, '0') + 'Z'
    } catch { return value }
  }
  if (key.endsWith('_atoms')) {
    const scale = key.includes('quantity') ? scales.quantity_scale : key.includes('price') ? scales.price_scale : scales.money_scale
    return exactPerpetualAmount(value, scale)
  }
  return value === null || value === undefined ? '—' : String(value)
}

function ledgerDisplayValue(key: string, value: unknown, scales: PerpetualScales, language: string): string {
  const exact = rowValue(key,value,scales)
  if (key.endsWith('_ns') && /^\d{4}-\d\d-\d\dT/.test(exact)) return exact.slice(0,19).replace('T',' ')+' UTC'
  if (key.endsWith('_atoms') && !key.includes('quantity')) return displayDecimal(exact)
  return ledgerValueLabel(key,exact,language)
}

function marketReferenceReason(reason: unknown, language: string): string {
  return reason === 'benchmark_not_configured'
    ? language === 'zh-Hant' ? '未設定市場價格比較。' : 'No market price reference was configured.'
    : language === 'zh-Hant' ? '目前無法提供市場價格比較。' : 'Market price reference is currently unavailable.'
}

const PERP_QUERY = { retry: false, gcTime: 0 } as const
const emptyCycleInputs = { side: '', completed: '', from: '', to: '', minimum: '', sort: 'native' }

function SelectedCycleFills({cycle,runId,candidateId,scales,currency,language,onFill}: {
  cycle: Record<string,unknown>;runId:string;candidateId:string;scales:PerpetualScales;currency:string;language:'en'|'zh-Hant';onFill:(id:string)=>void
}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const id=String(cycle.cycle_id)
  const query=useQuery({queryKey:['selected-cycle-fills',runId,candidateId,id],
    queryFn:({signal})=>api.perpetualDetailPage(runId,candidateId,'perpetual_fills',{cycleId:id,pageSize:100,signal}),staleTime:60000,...PERP_QUERY})
  const data=query.data as (typeof query.data & {run_id?:string;candidate_id?:string})
  const valid=data && data.available!==false && data.run_id===runId && data.candidate_id===candidateId
    && data.section==='perpetual_fills' && data.currency===currency && Object.keys(scales).every(key=>data.scales[key as keyof PerpetualScales]===scales[key as keyof PerpetualScales])
    && Array.isArray(data.rows) && data.rows.every(row=>typeof row.fill_id==='string'
      && (String(row.open_cycle_id)===id || String(row.close_cycle_id)===id))
  const complete=Boolean(valid && !data.pagination.has_next && data.pagination.offset===0 && data.rows.length===data.pagination.row_count)
  let duration:string|null=null
  if(cycle.completed===true && typeof cycle.entry_time_ns==='string' && typeof cycle.exit_time_ns==='string'
    && /^-?\d+$/.test(cycle.entry_time_ns) && /^-?\d+$/.test(cycle.exit_time_ns)) {
    const delta=BigInt(cycle.exit_time_ns)-BigInt(cycle.entry_time_ns)
    if(delta>=0n) duration=delta.toString()
  }
  return <div data-testid="selected-cycle-fills" style={{minWidth:0,overflowWrap:'anywhere'}}>
    <h3>{text("所選交易的成交紀錄","Fills for selected trade")} · {id}</h3>
    <p data-testid="cycle-holding-duration" title={duration===null?undefined:duration+' ns'}>{text('持有時間','Holding duration')}: {cycle.completed!==true
      ? text('未平倉；尚無已完成持有時間','Open; no completed holding duration')
      : duration===null ? text('保存時間未提供或無效','Saved times missing or invalid') : readableRecoveryDuration(duration,language)}</p>
    {query.isFetching ? <p className="inline-loading">{text('載入這筆交易的成交紀錄…','Loading fills for this trade…')}</p> : null}
    {!query.isFetching && !complete ? <p role="status" data-testid="cycle-fills-incomplete">{text('未完整列出：','Incomplete listing: ')}{data?.available===false ? data.reason : query.error || data && !valid
      ? text("成交紀錄未通過核對，請查看完整成交表。","Fill records failed verification; use the full fills table.")
      : text('尚有其他成交，請在完整成交表翻頁查看。','More fills may follow; browse the full fills table to view them.')}</p> : null}
    {!query.isFetching && valid ? <>
      <p className="muted">{text("按保存的開倉與平倉紀錄分組；反手成交可同時影響兩筆交易。手續費沿用該筆成交的保存值，不另分攤。","Grouped by saved opening and closing records; a reversal may affect two trades. Fees use the saved fill values without allocation.")}</p>
      {(['open_cycle_id','close_cycle_id'] as const).map(side=>{
        const rows=data.rows.filter(row=>String(row[side])===id)
        const closing=side==='close_cycle_id'
        if(closing && cycle.completed!==true) return <p key={side}>{text('尚未平倉，未提供出場價。','Still open; no exit price.')}</p>
        return <div key={side} data-testid={closing?'cycle-close-fills':'cycle-open-fills'}>
          <h4>{closing?text('平倉成交','Closing fills'):text('開倉成交','Opening fills')} · {complete && rows.length===1 ? text('單筆成交價','Single fill price'):text('逐筆成交','Individual fills')}</h4>
          {!rows.length ? <p>{text('本次查詢未列出此側成交。','No fills for this side in this response.')}</p> : null}
          <div className="data-table-wrap" style={{maxHeight:'28rem',overflow:'auto'}}><table className="data-table"><thead><tr>{[text('成交時間（UTC）','Fill time (UTC)'),text('精確價格','Exact price'),text('精確數量','Exact quantity'),text('成交手續費','Fill fee'),'fill_id'].map(label=><th key={label}>{label}</th>)}</tr></thead>
            <tbody>{rows.map(row=><tr key={String(row.fill_id)}><td style={{whiteSpace:'nowrap'}}>{rowValue('event_time_ns',row.event_time_ns,scales)}</td><td style={{whiteSpace:'nowrap'}}>{rowValue('price_atoms',row.price_atoms,scales)}</td><td style={{whiteSpace:'nowrap'}}>{rowValue('quantity_atoms',row.quantity_atoms,scales)}</td><td style={{whiteSpace:'nowrap'}}>{rowValue('fee_atoms',row.fee_atoms,scales)} {currency}</td><td><TrackingId value={String(row.fill_id)} language={language} onSelect={()=>onFill(String(row.fill_id))} /></td></tr>)}</tbody></table></div>
        </div>
      })}
    </> : null}
  </div>
}

function captureStatus(loading: boolean, error: boolean, available: boolean | undefined, rendered: boolean, reason?: string): {
  captureState: 'loading' | 'ready' | 'unavailable' | 'error'; captureReason?: string
} {
  if (loading) return {captureState:'loading'}
  if (error) return {captureState:'error',captureReason:reason || 'capture_content_error'}
  if (available === false) return {captureState:'unavailable',captureReason:reason || 'not_generated'}
  return {captureState:rendered ? 'ready' : 'loading'}
}

function groupMoney(value: string): string {
  const [whole, fraction] = value.split('.')
  const grouped = whole.replace(/\B(?=(\d{3})+(?!\d))/g, ',')
  return fraction === undefined ? grouped : grouped + '.' + fraction
}

function ReportMoneyValue({value,scale,currency,testId,tone='tone-neutral',prominent=false}: {value: unknown; scale: number; currency: string; testId: string;tone?:string;prominent?:boolean}) {
  const number = exactPerpetualAmount(value,scale)
  return <span className="money-value"><strong className={`metric-value metric-value-small ${tone}`} data-testid={testId} title={number+' '+currency}
    style={{fontSize:prominent?'22px':'clamp(0.875rem, 1.2vw, 1rem)',lineHeight:1.45,wordBreak:'normal',overflowWrap:'anywhere',fontVariantNumeric:'tabular-nums'}}>
    {groupMoney(displayDecimal(number))}</strong> <small className="chart-metadata">{currency}</small></span>
}

function readableRecoveryDuration(value: string, language: 'en' | 'zh-Hant'): string {
  if (!/^\d+$/.test(value)) return '—'
  const minutes = BigInt(value) / 60_000_000_000n
  const days = minutes / 1440n
  const hours = minutes % 1440n / 60n
  const remainder = minutes % 60n
  if (minutes === 0n) return language === 'zh-Hant' ? '少於 1 分鐘' : 'Less than 1 minute'
  return language === 'zh-Hant' ? `${days} 日 ${hours} 小時 ${remainder} 分鐘` : `${days} d ${hours} h ${remainder} min`
}

function durationPresentation(value:string|null|undefined,language:'en'|'zh-Hant') {
  if(typeof value!=='string'||!/^\d+$/.test(value))return {value:'—',unit:''}
  const days=BigInt(value)/86_400_000_000_000n,hours=BigInt(value)/3_600_000_000_000n
  return {value:(days>0n?days:hours>0n?hours:BigInt(value)/60_000_000_000n).toString(),unit:days>0n?(language==='zh-Hant'?'日':'days'):hours>0n?(language==='zh-Hant'?'小時':'hours'):(language==='zh-Hant'?'分鐘':'minutes')}
}
function ReportDurationValue({value,language,testId}:{value:string|null|undefined;language:'en'|'zh-Hant';testId:string}) {
  const shown=durationPresentation(value,language)
  return <span><strong className="metric-value" data-testid={testId} title={value==null?undefined:readableRecoveryDuration(value,language)+' · '+value+' ns'}>{shown.value}</strong> <span className="chart-metadata">{shown.unit}</span></span>
}

export function LongestDrawdown({duration,segment,language,time,readableTime}:{duration:string;segment:{status:string;peak_time_ns:string;recovery_time_ns:string|null;observed_until_time_ns?:string}|null;language:'en'|'zh-Hant';time:(value:string)=>string;readableTime:(value:string)=>string}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const shown=durationPresentation(duration,language)
  const endpoint=(value:unknown)=>typeof value==='string' && /^-?\d+$/.test(value) ? <time title={time(value)}>{readableTime(value).split(' ')[0]}</time> : '—'
  const end=segment?.status==='recovered'?segment.recovery_time_ns:segment?.observed_until_time_ns
  return <div className="drawdown-duration" data-testid="equity-report-longest-duration">
    <div className="metric-label">{labelHelp(text('最長回撤期','Longest drawdown'),text('由保存的淨值前高起，直到恢復前高；尚未恢復只計至觀察終點。','From the saved equity peak to recovery; unrecovered periods end at the saved observation endpoint.'))}</div>
    <strong className="drawdown-duration-value" title={readableRecoveryDuration(duration,language)+' · '+duration+' ns'}>{shown.value}</strong><small className="chart-metadata"> {shown.unit} </small>
    {segment && <span className="semantic-badge">{segment.status==='recovered'?text('已恢復','Recovered'):text('尚未恢復','Unrecovered')}</span>}
    {segment && <div className="drawdown-timeline" data-testid="equity-report-highlight"><span>{endpoint(segment.peak_time_ns)}</span><span className="drawdown-connector" aria-hidden="true"/><span>{endpoint(end)}<small>{segment.status==='recovered'?text('恢復','Recovery'):text('觀察至','Observed until')}</small></span></div>}
  </div>
}

function MarketPriceReferenceCard({detail,runId,candidateId,language}: {detail:PerpetualDetail;runId:string;candidateId:string;language:'en'|'zh-Hant'}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const summaryOnly=detail.result_materialization==='summary_only'
  const query=useQuery({queryKey:['market-price-reference',runId,candidateId],
    queryFn:({signal})=>api.marketPriceReference(runId,candidateId,signal),enabled:!summaryOnly,...PERP_QUERY})
  const report=query.data
  const hideUnconfigured=memberEmbed && report?.available===false && report.reason==='benchmark_not_configured'
  const count=(v:unknown)=>typeof v==='number' && Number.isSafeInteger(v) && v>=0
  const ns=(v:unknown)=>typeof v==='string' && /^-?\d{1,20}$/.test(v) && BigInt(v)>=-(2n**63n) && BigInt(v)<2n**63n
  const finite=(v:unknown)=>v===null || typeof v==='number' && Number.isFinite(v)
  const hash=(v:unknown)=>typeof v==='string' && /^(?:sha256:)?[a-fA-F0-9]{64}$/.test(v)
  const valid=report && report.schema_version==='market_price_reference.v1' && report.run_id===runId && report.candidate_id===candidateId
    && report.tradable===false && report.base===100 && typeof report.available==='boolean'
    && report.definitions && typeof report.definitions==='object' && !Array.isArray(report.definitions) && Object.values(report.definitions).every(v=>typeof v==='string')
    && Array.isArray(report.display_points) && report.display_points.length<=2000
    && (!report.available ? typeof report.reason==='string' && report.reason.length>0 && !report.display_points.length
      : hash(report.valuation_source_hash) && hash(report.reference_source_hash)
        && [report.feature_id,report.provider,report.symbol].every(v=>typeof v==='string' && v.length>0)
        && ns(report.max_age_ns) && BigInt(report.max_age_ns)>=0n && ns(report.first_common_time_ns) && ns(report.last_common_time_ns)
        && [report.valuation_row_count,report.reference_row_count,report.common_count,report.missing_count].every(count)
        && report.common_count>0 && report.common_count+report.missing_count===report.valuation_row_count
        && report.display_points.length>0 && report.display_points.every((p,i,points)=>p && count(p.row_index) && p.row_index<report.valuation_row_count
          && ns(p.observation_time_ns) && typeof p.session_label==='string' && finite(p.market_index) && finite(p.strategy_index)
          && (p.reference_row_index===null || count(p.reference_row_index) && p.reference_row_index<report.reference_row_count)
          && count(p.missing_rows_before) && (p.missing_reason===null || typeof p.missing_reason==='string')
          && (i===0 || p.row_index>points[i-1].row_index && BigInt(p.observation_time_ns)>=BigInt(points[i-1].observation_time_ns))))
  const rows=valid && report.available ? report.display_points.flatMap(point=>{
    const time=rowValue('observation_time_ns',point.observation_time_ns,detail.execution_spec.account.scales)
    const value={time,market:point.market_index,strategy:point.strategy_index}
    return point.missing_rows_before>0 ? [{time,market:null,strategy:null},value] : [value]
  }) : []
  const hover='%{x}<br>'+text('基數 100','Base 100')+': %{y:.2f}<br>'+text('市場參考為非可交易帳戶','Market reference is non-tradable')+'<extra>%{fullData.name}</extra>'
  if (hideUnconfigured) return null
  return <SectionCard title={text('市場價格比較','Market price comparison')}
    actions={<InfoHint label={text('市場價格比較','Market price reference')} body={text('將起點設為 100 比較市場價格變化。比較線未計手續費、資金費、滑點、保證金或清算，不能當作買入持有帳戶績效或超額報酬。','Base 100 is a common starting point for visual comparison, not account returns or excess returns. The reference line does not simulate fees, funding, slippage, margin or liquidation; it is not an executed buy-and-hold benchmark account.')} />}>
    <div data-testid="market-price-reference" style={{minWidth:0,overflowWrap:'anywhere'}}>
      {summaryOnly ? <p data-testid="market-reference-summary">{text('僅保存摘要；需完整重播保存資料後才有市場價格比較。','Summary only; a full saved replay is required for the market price reference.')}</p>
        : query.isFetching ? <p className="inline-loading">{text('載入市場價格比較…','Loading market price reference…')}</p>
        : query.error || report && !valid ? <p role="alert" data-testid="market-reference-error">{text("市場參考未能讀取或通過核對，暫不顯示。","Market reference data could not be read or verified; values are not shown.")}</p>
        : valid && !report.available ? <p data-testid="market-reference-unavailable" title={String(report.reason)}>{marketReferenceReason(report.reason,language)}</p> : null}
      {!summaryOnly && !query.isFetching && valid && report.available ? <>
        <div data-testid="market-reference-chart"><Plot data={[
          {type:'scatter',mode:'lines+markers',marker:{size:4},name:text('策略資金','Strategy equity'),x:rows.map(p=>p.time),y:rows.map(p=>p.strategy),connectgaps:false,hovertemplate:hover},
          {type:'scatter',mode:'lines+markers',marker:{size:4},name:text('市場價格','Market prices'),x:rows.map(p=>p.time),y:rows.map(p=>p.market),connectgaps:false,hovertemplate:hover},
        ]} layout={makeChartLayout({autosize:true,xTitle:text('觀察時間（UTC）','Observation time (UTC)'),yTitle:text('起點 = 100','Starting value = 100'),
          margin:{l:64,r:20,b:58},legend:{orientation:'h',font:{size:10,color:'#94a3b8'}}})}
          config={plotConfig} className="plot-card" useResizeHandler style={{width:'100%',height:'360px'}} /></div>
        <details data-testid="market-reference-source"><summary>{text('來源與完整觀察範圍','Sources and full observation range')}</summary>
          <p>{report.provider} · {report.symbol} · {report.feature_id}</p>
          <p>{text('完整估值／參考／共同／缺值／展示點','Full valuations / reference rows / common / missing / display points')}: {report.valuation_row_count} / {report.reference_row_count} / {report.common_count} / {report.missing_count} / {report.display_points.length}</p>
          <p>{rowValue('first_common_time_ns',report.first_common_time_ns,detail.execution_spec.account.scales)} → {rowValue('last_common_time_ns',report.last_common_time_ns,detail.execution_spec.account.scales)}</p>
          <p>{text('估值來源 hash','Valuation source hash')}: {report.valuation_source_hash}</p><p>{text('參考來源 hash','Reference source hash')}: {report.reference_source_hash}</p>
          {Object.entries(report.definitions).map(([key,value])=><p key={key}>{key}: {value}</p>)}
        </details>
      </> : null}
    </div>
  </SectionCard>
}

type ReportCardProps<T> = {
  query:{data:T|undefined;isFetching:boolean;error:unknown};account:{identity:{base_currency:string};scales:PerpetualScales}
  summaryOnly?:boolean;runId:string;candidateId:string;language:'en'|'zh-Hant';cash?:boolean;verifiedSourceHashes?:string[]
}

function PerpetualTradeQualityCard({detail, runId, candidateId, language, tradeSummary}: {detail: PerpetualDetail; runId: string; candidateId: string; language: 'en' | 'zh-Hant'; tradeSummary?: ReactNode}) {
  const summaryOnly = detail.result_materialization === 'summary_only'
  const query = useQuery({queryKey:['perpetual-trade-report',runId,candidateId],
    queryFn:({signal})=>api.perpetualTradeReport(runId,candidateId,signal), enabled:!summaryOnly, ...PERP_QUERY})
  return <NativeTradeReportCard query={query} account={detail.execution_spec.account} summaryOnly={summaryOnly} runId={runId} candidateId={candidateId} language={language} tradeSummary={tradeSummary} />
}

export function NativeTradeReportCard({query,account,summaryOnly=false,runId,candidateId,language,cash=false,verifiedSourceHashes,tradeSummary}: ReportCardProps<AccountTradeReport> & {tradeSummary?: ReactNode}) {
  const text = (zh:string,en:string) => language === 'zh-Hant' ? zh : en
  const report = query.data
  const atoms = (value: unknown) => typeof value === 'string' && /^-?\d+$/.test(value)
  const count = (value: unknown) => typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
  const stats = report?.statistics
  const top = report?.positive_top_20_percent
  const [renderedReport,setRenderedReport] = useState<unknown>(null)
  const [renderedOutcome,setRenderedOutcome] = useState<unknown>(null)
  const [renderedLorenz,setRenderedLorenz] = useState<unknown>(null)
  const [renderedPercentage,setRenderedPercentage] = useState<unknown>(null)
  const [renderedAcf,setRenderedAcf] = useState<unknown>(null)
  const [failedReport,setFailedReport] = useState<unknown>(null)
  const identityValid = report && report.schema_version === (cash ? 'cash_trade_report.v1' : 'perpetual_trade_report.v1') && report.run_id === runId
    && report.candidate_id === candidateId && report.scope === 'candidate' && report.currency === account.identity.base_currency
    && report.money_scale === account.scales.money_scale && report.histogram_basis === 'net_realized_currency_amount'
    && typeof report.available === 'boolean' && (report.source_hash === null ? !report.available : /^sha256:[a-f0-9]{64}$/.test(report.source_hash))
  const percentage = percentageAnalysis(report,verifiedSourceHashes)
  const percentageValid=!cash || report?.percentage_analysis?.available!==true || percentage.available
  const valid = identityValid && percentageValid && (report.available
    ? ['mixed','no_completed_cycles','all_zero','all_winning','all_losing'].includes(report.capability_status) && stats && ['completed_count','open_count','winning_count','losing_count','breakeven_count'].every(key=>count(stats[key as keyof typeof stats]))
      && [stats.completed_net_realized_atoms,stats.positive_net_realized_atoms,stats.negative_net_realized_atoms].every(atoms)
      && stats.winning_count+stats.losing_count+stats.breakeven_count===stats.completed_count
      && (report.cycle_row_count == null || count(report.cycle_row_count) && report.cycle_row_count===stats.completed_count+stats.open_count)
      && (report.positive_gini == null || typeof report.positive_gini==='number' && Number.isFinite(report.positive_gini) && report.positive_gini>=0 && report.positive_gini<=1)
      && (report.positive_lorenz == null || report.positive_lorenz.population==='positive_completed_cycles_ascending_net_realized_atoms'
        && report.positive_lorenz.positive_cycle_count===stats.winning_count && report.positive_lorenz.all_positive_atoms===stats.positive_net_realized_atoms
        && Array.isArray(report.positive_lorenz.display_points) && report.positive_lorenz.display_points.length>=2 && report.positive_lorenz.display_points.length<=201
        && report.positive_lorenz.display_points.every(p=>Number.isFinite(p.cycle_fraction)&&Number.isFinite(p.profit_fraction)&&p.cycle_fraction>=0&&p.cycle_fraction<=1&&p.profit_fraction>=0&&p.profit_fraction<=p.cycle_fraction+1e-12))
      && (stats.profit_factor === null || (typeof stats.profit_factor === 'number' && Number.isFinite(stats.profit_factor)))
      && Array.isArray(report.histogram) && report.histogram.length <= 20 && report.histogram.every(bin=>atoms(bin.lower_atoms)&&atoms(bin.upper_atoms)&&count(bin.count))
      && (top === null || (top && top.population === 'positive_completed_cycles_top_ceil_20_percent' && count(top.positive_cycle_count) && count(top.selected_cycle_count)
        && atoms(top.selected_positive_atoms) && atoms(top.all_positive_atoms) && Number.isFinite(top.fraction)))
    : stats === null && typeof report.reason === 'string' && report.reason.length > 0)
  const currency = account.identity.base_currency
  const scale = account.scales.money_scale
  const amount = (value: unknown) => exactPerpetualAmount(value,scale) + ' ' + currency
  const amountStats = stats && <div className="trade-stat-group" style={{display:'contents'}}>
    <div className="metric-grid metric-grid-tight">{([
      ['positive_net_realized_atoms',text('正損益合計','Positive PnL')],['negative_net_realized_atoms',text('負損益合計','Negative PnL')],
    ] as const).map(([key,label])=><div className="metric-card compact" key={key}><div className="metric-label">{label}</div><ReportMoneyValue value={stats[key]} scale={scale} currency={currency} testId={'trade-report-'+key} tone={pnlTone(stats[key])} /></div>)}</div>
    {([
      [stats.positive_net_realized_atoms, stats.winning_count, text('平均盈利金額','Mean winning PnL')],
      [stats.negative_net_realized_atoms, stats.losing_count, text('平均虧損金額','Mean losing PnL')],
    ] as const).map(([sum, count, label]) => <div className="metric-card compact" key={label}>
      <div className="metric-label">{label}</div>
      <strong className={`metric-value ${count ? pnlTone(sum) : 'tone-neutral'}`} title={count ? amount(sum)+' / '+count : undefined}>
        {groupMoney(meanPerpetualAmount(sum,count,scale))}
      </strong> <small className="chart-metadata">{currency}</small>
    </div>)}
  </div>
  const streakStats = !query.isFetching && valid && report && <div className="trade-board-streak" style={{display:'contents'}}>
    <NativeStreaks report={report} language={language} />
  </div>
  return <SectionCard captureId={summaryOnly ? undefined : 'perpetual_trade_quality'}
    {...captureStatus(query.isFetching,Boolean(query.error || report && !valid || report && failedReport === report),report?.available,
      Boolean(valid && report.available && (!report.histogram.length || renderedReport === report)
        && (!stats?.completed_count || renderedOutcome===report) && (!report.positive_lorenz || renderedLorenz===report)
        && (!percentage.available || (!percentage.histogram.length || renderedPercentage===report) && (!percentage.acf.available || renderedAcf===report))),report?.reason || 'trade_report_invalid')}
    title={text('交易表現', 'Trade performance')}>
    <div className="trade-board trade-analysis-grid" data-testid="perpetual-trade-quality" style={{minWidth:0,overflowWrap:'anywhere'}}>
      {tradeSummary && <div className="member-trade-summary">{tradeSummary}</div>}
      {summaryOnly ? <p>{text('僅保存摘要；請重播所選參數組合以產生交易報告。', 'Summary only; replay the selected candidate to generate a trade report.')}</p>
        : query.isFetching ? <p className="inline-loading">{text('載入交易報告…', 'Loading trade report…')}</p>
        : query.error || (report && !valid) ? <p role="alert" className="page-error" data-testid="trade-report-error">{text("交易資料未能讀取或通過核對，暫不顯示統計。", "Trade data could not be read or verified; statistics are not shown.")}</p>
        : valid && !report.available ? <p data-testid="trade-report-unavailable">{text('未提供交易報告：', 'Trade report not provided: ')}<span title={report.reason ?? undefined}>{text('這份保存結果缺少分析所需資料。','This saved result lacks the data required for analysis.')}</span></p> : null}
      {!query.isFetching && valid && report.available && stats ? <>
        {stats.completed_count === 0 ? <>
          <div className="metric-grid metric-grid-tight">{([
            ['completed_count',text('已平倉','Closed')],['open_count',text('未平倉','Open')],
          ] as const).map(([key,label])=><div className="metric-card compact" key={key}><div className="metric-label">{label}</div><strong className="metric-value" data-testid={'trade-report-'+key}>{stats[key]}</strong></div>)}</div>
          <p data-testid="trade-report-zero">{text('未有已平倉交易，勝率及交易報酬暫不適用。','There are no completed trades; win rate and trade returns do not apply yet.')}</p>
        </> : <>
        <NativeCycleMetrics report={report} language={language} account={account} />
        {!memberEmbed && amountStats}
        <div className="trade-board-footnote">
        <div className="metric-card compact" data-testid="trade-report-mean-amount" title={stats.mean_pnl ? `${exactPerpetualAmount(stats.mean_pnl.atoms_numerator,account.scales.money_scale)} ${account.identity.base_currency} / ${stats.mean_pnl.completed_cycle_denominator}` : undefined}><div className="metric-label">{labelHelp(text('平均交易損益','Mean trade PnL'),text('淨損益合計除以已平倉交易數，四捨五入至小數點後兩位；精確分數保留在提示。','Total net PnL divided by completed trades, rounded to two decimal places; the exact fraction remains in the tooltip.'))}</div><strong className={`metric-value ${stats.mean_pnl && stats.mean_pnl.completed_cycle_denominator>0?pnlTone(stats.completed_net_realized_atoms):'tone-neutral'}`}>{stats.mean_pnl
          ? groupMoney(meanPerpetualAmount(stats.mean_pnl.atoms_numerator,stats.mean_pnl.completed_cycle_denominator,account.scales.money_scale)) : '—'}</strong> <span className="chart-metadata">{account.identity.base_currency}</span>{!stats.mean_pnl && <span className="chart-metadata">{text('未提供：沒有已平倉交易','Not provided: no completed trades')}</span>}</div>

        <div className="metric-card compact" data-testid="trade-report-concentration" title={top ? String(top.selected_cycle_count) + ' / ' + String(top.positive_cycle_count) : 'positive completed cycles: top ceil(20%)'}><div className="metric-label">{labelHelp(text('盈利集中度','Profit concentration'),text('盈利最多的前兩成已平倉盈利交易，占全部盈利的比例；筆數向上取整。','Share of total positive profit earned by the top fifth of completed winning trades, with the count rounded up.')+(top?` ${text('筆數','Trades')}: ${top.selected_cycle_count} / ${top.positive_cycle_count}; ${text('盈利金額','Positive profit')}: ${exactPerpetualAmount(top.selected_positive_atoms,account.scales.money_scale)} / ${exactPerpetualAmount(top.all_positive_atoms,account.scales.money_scale)} ${account.identity.base_currency}.`:''))}</div><strong className="metric-value">{top
          ? nativeNumber(top.fraction,language,'percent')
          : text('未提供','Not provided')}</strong></div>
        </div>
        {!memberEmbed && <div className="trade-analysis-panel trade-board-main" style={{order:7}} data-chart="mean-realized-pnl">
          <header className="trade-analysis-header"><h4>{text('平均已實現損益','Mean realized PnL')} <small>{currency}</small></h4></header>
          <Plot className="trade-analysis-plot" useResizeHandler config={plotConfig} data={[{
            type:'bar',
            x:[text('盈利','Winning'),text('虧損','Losing')],
            y:[stats.winning_count ? Number(exactPerpetualAmount(stats.positive_net_realized_atoms,scale))/stats.winning_count : null,
               stats.losing_count ? Number(exactPerpetualAmount(stats.negative_net_realized_atoms,scale))/stats.losing_count : null],
            customdata:[stats.winning_count ? amount(stats.positive_net_realized_atoms)+' / '+stats.winning_count : '—',
                        stats.losing_count ? amount(stats.negative_net_realized_atoms)+' / '+stats.losing_count : '—'],
            marker:{color:['#7ae0a4','#ff9b8d']},
            hovertemplate:'%{x}<br>%{y:,.2f}<br>%{customdata}<extra></extra>',
          }]} layout={makeChartLayout({autosize:true,margin:{l:64,r:20,t:18,b:48}})} />
        </div>}
        <PerpetualTradeAnalysisCharts report={report} language={language} onRendered={kind=>{
          if(kind==='outcome') setRenderedOutcome((current:unknown)=>current===report?current:report)
          else setRenderedLorenz((current:unknown)=>current===report?current:report)
        }} onError={()=>setFailedReport(report)} />
        <PerpetualPercentageAnalysis report={report} verifiedSourceHashes={verifiedSourceHashes} language={language}
          renderStats={memberEmbed ? returnStats => <div className="member-trade-kpis" data-testid="member-trade-kpis">
            {amountStats}{returnStats}{streakStats}
          </div> : undefined} onRendered={kind=>{
          if(kind==='percentage')setRenderedPercentage((current:unknown)=>current===report?current:report)
          else setRenderedAcf((current:unknown)=>current===report?current:report)
        }} onError={()=>setFailedReport(report)} />
        <div className="trade-analysis-panel trade-board-amount trade-board-main" style={{order:4}}><header className="trade-analysis-header"><h4 data-testid="trade-report-amount-basis">{labelHelp(text('損益金額分佈','PnL amount distribution'),text(`已實現淨損益 ${account.identity.base_currency} 金額分佈，與百分比報酬分開。各柱依下列金額區間排序；完整金額可選取複製。`,`Distribution of net realized ${account.identity.base_currency} amounts, separate from percentage returns. Bars follow the amount ranges below; exact amounts can be selected and copied.`))}</h4></header>
        {report.histogram.length ? <div data-testid="trade-report-histogram"><Plot onInitialized={()=>setRenderedReport(report)} onUpdate={()=>setRenderedReport((current: unknown)=>current === report ? current : report)} onError={()=>setFailedReport(report)} data={[{type:'bar',
          x:report.histogram.map((_,index)=>index),y:report.histogram.map(bin=>bin.count),
          customdata:report.histogram.map(bin=>amount(bin.lower_atoms)+' → '+amount(bin.upper_atoms)),
          hovertemplate:text('[%{customdata}]：%{y:,d} 筆<extra></extra>','[%{customdata}]: %{y:,d} trades<extra></extra>')}]}
          layout={makeChartLayout({autosize:true,xTitle:text(`損益金額區間（${account.identity.base_currency}）`,`PnL amount range (${account.identity.base_currency})`),yTitle:text('已平倉交易數','Completed trade count'),xaxis:{type:'linear',tickmode:'array',tickvals:report.histogram.map((_,i)=>i).filter(i=>i%Math.max(1,Math.ceil(report.histogram.length/4))===0),ticktext:report.histogram.filter((_,i)=>i%Math.max(1,Math.ceil(report.histogram.length/4))===0).map(bin=>groupMoney(displayDecimal(exactPerpetualAmount(bin.lower_atoms,scale)))),automargin:true}})}
          config={plotConfig} className="trade-analysis-plot" useResizeHandler style={{width:'100%',height:'320px'}} />
          <details data-testid="trade-report-exact-bins"><summary>{text(`查看全部 ${report.histogram.length} 個區間的精確金額`,`View exact amounts for all ${report.histogram.length} bins`)}</summary><dl>{report.histogram.map((bin,index)=><div key={index}><dt>{amount(bin.lower_atoms)} → {amount(bin.upper_atoms)}</dt><dd>{bin.count} {text('筆','trades')}</dd></div>)}</dl></details>
        </div> : null}
        </div>
        </>}
      </> : null}
      {(!memberEmbed || !stats?.completed_count) && streakStats}

    </div>
  </SectionCard>
}

function PerpetualEquityReportCard({detail, runId, candidateId, language}: {detail: PerpetualDetail; runId: string; candidateId: string; language: 'en' | 'zh-Hant'}) {
  const summaryOnly = detail.result_materialization === 'summary_only'
  const query = useQuery({queryKey:['perpetual-equity-report',runId,candidateId],queryFn:({signal})=>api.perpetualEquityReport(runId,candidateId,signal),enabled:!summaryOnly,...PERP_QUERY})
  return <NativeEquityReportCard query={query} account={detail.execution_spec.account} summaryOnly={summaryOnly} runId={runId} candidateId={candidateId} language={language} />
}

// Arrange saved values only; missing calendar cells remain null.
export function savedMonthlyCalendar(months: AccountEquityReport['months']) {
  const years = Array.from(new Set(months.map(period => period.period.slice(0,4)))).sort()
  const cells = Array.from({length:12}, (_,monthIndex) => years.map(year =>
    months.find(period => period.period === year + '-' + String(monthIndex + 1).padStart(2,'0')) ?? null))
  return {years, cells, z:cells.map(row => row.map(period => period?.simple_return ?? null))}
}

export function NativeEquityReportCard({query,account,summaryOnly=false,runId,candidateId,language,cash=false}: ReportCardProps<AccountEquityReport>) {
  const text = (zh:string,en:string) => language === 'zh-Hant' ? zh : en
  const report = query.data
  const stats = report?.statistics
  const [renderedReport,setRenderedReport] = useState<unknown>(null)
  const [renderedMonths,setRenderedMonths] = useState<unknown>(null)
  const [failedReport,setFailedReport] = useState<unknown>(null)
  const integer = (value: unknown) => typeof value === 'string' && /^-?\d+$/.test(value)
  const count = (value: unknown) => typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
  const ratio = (value: unknown) => value === null || typeof value === 'number' && Number.isFinite(value)
  const maxDdSeg = report?.maximum_drawdown_segment
  const maxDdValid = maxDdSeg === undefined || maxDdSeg === null
    || (typeof maxDdSeg === 'object' && count(maxDdSeg.peak_row_index) && count(maxDdSeg.first_underwater_row_index)
      && count(maxDdSeg.trough_row_index) && (maxDdSeg.recovery_row_index === null || count(maxDdSeg.recovery_row_index))
      && integer(maxDdSeg.peak_time_ns) && integer(maxDdSeg.trough_time_ns) && integer(maxDdSeg.observed_until_time_ns)
      && integer(maxDdSeg.duration_ns) && ['open','recovered'].includes(maxDdSeg.status)
      && (maxDdSeg.recovery_time_ns === null || integer(maxDdSeg.recovery_time_ns))
      && typeof maxDdSeg.drawdown === 'number' && Number.isFinite(maxDdSeg.drawdown) && maxDdSeg.drawdown <= 0)
  const valid = report && report.schema_version === (cash ? 'cash_equity_report.v1' : 'perpetual_equity_report.v1') && report.run_id === runId
    && report.candidate_id === candidateId && report.scope === 'candidate' && report.currency === account.identity.base_currency
    && report.money_scale === account.scales.money_scale && typeof report.available === 'boolean' && count(report.valuation_row_count)
    && (report.source_hash === null ? !report.available : /^(?:sha256:)?[a-fA-F0-9]{64}$/.test(report.source_hash))
    && Array.isArray(report.display_points) && report.display_points.length <= 2000 && report.display_points.every(point=>count(point.row_index) && integer(point.observation_time_ns) && integer(point.equity_atoms) && ratio(point.drawdown))
    && maxDdValid
    && Array.isArray(report.recovery_segments) && report.recovery_segments.length <= 20 && count(report.recovery_segments_omitted_count)
    && report.recovery_segments.every(segment=>integer(segment.peak_time_ns) && integer(segment.duration_ns) && ['open','recovered'].includes(segment.status) && (segment.recovery_time_ns === null || integer(segment.recovery_time_ns)))
    && [report.months,report.years].every(periods=>Array.isArray(periods) && periods.every(period=>period.coverage === 'observed' && period.partial === true && integer(period.baseline_equity_atoms) && integer(period.ending_equity_atoms) && ratio(period.simple_return)))
    && report.months.every(period=>/^\d{4}-(0[1-9]|1[0-2])$/.test(period.period) && typeof period.first_session_label === 'string' && typeof period.last_session_label === 'string')
    && new Set(report.months.map(period=>period.period)).size === report.months.length
    && (report.available ? stats && integer(stats.opening_equity_atoms) && integer(stats.terminal_equity_atoms) && integer(stats.start_time_ns) && integer(stats.end_time_ns)
      && (stats.average_drawdown === undefined || ratio(stats.average_drawdown) && (stats.average_drawdown === null || stats.average_drawdown <= 0))
      && (stats.recovery_factor === undefined || ratio(stats.recovery_factor))
      && [stats.recovered_duration_p75_ns,stats.recovered_duration_p90_ns].every(value=>value === undefined || value === null || typeof value === 'string' && /^\d+$/.test(value))
      && ratio(stats.maximum_drawdown) && ratio(stats.total_simple_return) && count(stats.recovery_segment_count) && count(stats.recovered_segment_count) && integer(stats.longest_observed_duration_ns)
      : stats === null && typeof report.reason === 'string' && report.reason.length > 0)
  const monthlyCalendar = savedMonthlyCalendar(valid && report.available ? report.months : [])
  const monthLabels = Array.from({length:12}, (_,index) => text((index + 1) + '月', ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'][index]))
  const equityUnit = report?.public_value_basis === 'index_base_100'
    ? text('指數點','index points') : account.identity.base_currency
  const amount = (value: unknown) => displayDecimal(exactPerpetualAmount(value,account.scales.money_scale)) + ' ' + equityUnit
  const percent = (value: number | null, reason: string | null) => value === null ? '—'
    : new Intl.NumberFormat(language,{style:'percent',minimumFractionDigits:2,maximumFractionDigits:2}).format(value)
  const time = (value: string) => rowValue('observation_time_ns',value,account.scales)
  const readableTime = (value:string) => ledgerDisplayValue('observation_time_ns',value,account.scales,language)
  const reasonText = (reason?: string | null) => ({
    no_positive_running_peak: text('沒有正數歷史高點可計算回撤','No positive running peak is available'),
    non_positive_opening_equity: text('期初淨值為零或負數，無法計算報酬率。','Opening equity is zero or negative, so its return percentage cannot be calculated.'),
    no_negative_drawdown: text('期間內沒有回撤，因此不計算恢復因子。','There was no drawdown during this period, so the recovery factor is not calculated.'),
    no_recovered_segments: text('期間內沒有已恢復的回撤，因此不計算恢復時間。','No drawdown recovered during this period, so recovery duration is not calculated.'),
  } as Record<string,string>)[reason ?? ''] ?? text('此報告尚未提供這項分析','This report does not yet provide this analysis')
  const riskHelp = (definition: string, value: number | string | null | undefined, reason?: string | null) => definition + (value == null
    ? ' ' + reasonText(reason)
    : typeof value === 'number' && !Number.isFinite(value) ? ' ' + text('計算結果不是有效數字，暫不顯示。','The result is not a valid number and is not shown.') : '')
  const riskValue = (value: number | null | undefined, _reason?: string | null, percentage = false) => value == null || !Number.isFinite(value)
    ? '—'
    : new Intl.NumberFormat(language,{minimumFractionDigits:2,maximumFractionDigits:2,...(percentage ? {style:'percent' as const} : {})}).format(value)
  const durationValue = (value: string | null | undefined) => value == null
    ? '—'
    : readableRecoveryDuration(value,language)
  // The producer always retains a longest native segment and the deepest drawdown segment; never infer endpoints from chart samples.
  const longestSegment = valid && report.available ? report.recovery_segments.reduce<(typeof report.recovery_segments)[number] | null>(
    (longest,segment)=>!longest || BigInt(segment.duration_ns) > BigInt(longest.duration_ns) ? segment : longest,null) : null
  const maxDrawdownSegment = valid && report.available ? (report.maximum_drawdown_segment ?? null) : null
  return <SectionCard captureId={summaryOnly ? undefined : 'perpetual_equity_report'}
    {...captureStatus(query.isFetching,Boolean(query.error || report && !valid || report && failedReport === report),report?.available,
      Boolean(valid && report.available && (!report.display_points.length || renderedReport === report)
        && (!report.months.length || renderedMonths === report)),report?.reason || 'equity_report_invalid')}
    title={text("回撤與報酬","Drawdown and returns")}>
    <div data-testid="perpetual-equity-report" style={{minWidth:0,overflowWrap:'anywhere'}}>
      {summaryOnly ? <p>{text('僅保存摘要；請重播所選參數組合以產生估值報告。','Summary only; replay the selected candidate to generate an equity report.')}</p>
        : query.isFetching ? <p className="inline-loading">{text('載入估值報告…','Loading equity report…')}</p>
        : query.error || report && !valid ? <p role="alert" className="page-error" data-testid="equity-report-error">{text("淨值資料未能讀取或通過核對，暫不顯示。","Equity data could not be read or verified; values are not shown.")}</p>
        : valid && !report.available ? <p data-testid="equity-report-unavailable">{text('保存結果尚未提供可核驗的估值分析。','Verified valuation analysis is unavailable for this saved result.')}</p> : null}
      {!query.isFetching && valid && report.available && stats ? <>
        <div className="analysis-group risk-focus">
        <div className="drawdown-panels"><DrawdownSummary
          maximum={{label:labelHelp(cash ? text('最大回撤','Maximum drawdown') : text('期間內最大回撤','Full-period maximum drawdown'),text('依每筆已保存帳戶估值（含日內）計算，可能不同於每日收市摘要；負號表示下跌。','Uses every saved account valuation, including intraday observations; it may differ from the session-close summary.')),value:percent(stats.maximum_drawdown,stats.maximum_drawdown_reason),tone:metricTone('max_drawdown',stats.maximum_drawdown),testId:'equity-report-mdd'}}
          opening={{label:text('期初淨值','Opening equity'),value:<ReportMoneyValue value={stats.opening_equity_atoms} scale={account.scales.money_scale} currency={equityUnit} testId="equity-report-opening" />}}
          terminal={{label:text('期末淨值','Terminal equity'),value:<ReportMoneyValue value={stats.terminal_equity_atoms} scale={account.scales.money_scale} currency={equityUnit} testId="equity-report-terminal" />}}
          period={{label:labelHelp(text('區間報酬','Period return'),text('保存區間的總淨值變化比例，未年化。報酬與回撤取自保存結果；曲線顯示部分估值點。','Period return, not annualized. Returns and drawdowns use the saved report; the chart displays sampled valuations.')),value:percent(stats.total_simple_return,stats.total_return_reason),tone:metricTone('total_return',stats.total_simple_return)}}
          average={{label:labelHelp(text('平均回撤','Average episode drawdown'),riskHelp(text('每個回撤區間的最深跌幅取平均，按每次保存的帳戶淨值計算，包括日內波動。','Mean of the deepest drawdown in each episode, using every saved account valuation, including intraday movements.'),stats.average_drawdown,stats.average_drawdown_reason)),value:riskValue(stats.average_drawdown,stats.average_drawdown_reason,true),tone:metricTone('average_drawdown',stats.average_drawdown),testId:'equity-report-average-drawdown'}}
          recovery={{label:labelHelp(text('恢復因子','Recovery factor'),riskHelp(text('區間報酬除以最大回撤的絕對值。','Period return divided by the absolute maximum drawdown.'),stats.recovery_factor,stats.recovery_factor_reason)),value:riskValue(stats.recovery_factor,stats.recovery_factor_reason),testId:'equity-report-recovery-factor'}} /><section><LongestDrawdown duration={stats.longest_observed_duration_ns} segment={longestSegment} language={language} time={time} readableTime={readableTime} /></section></div>
        <details className="tail-risk-comparison" data-testid="observation-risk-details" open><summary>{text('歷史較差的淨值變動','Historical lower equity changes')} <InfoHint label={text('歷史較差的淨值變動','Historical lower equity changes')} body={text('每兩筆已保存淨值之間的升跌；把本次結果中較差的 5% 挑出來，顯示 1%／5% 的分界及平均。只描述這次回測，不是未來預測；日線和分鐘線不能直接相比。','Changes between consecutive saved asset snapshots. Shows the cutoff and average of the lower 5% in this backtest, not a forecast. Daily and minute records cannot be compared directly.')+' '+text(`本次 ${report.observation_risk?.sample_count ?? '—'} 次變動，採用 ${report.observation_risk?.tail_sample_count ?? '—'} 次；筆數向上取整，不年化。`,`This result has ${report.observation_risk?.sample_count ?? '—'} changes; ${report.observation_risk?.tail_sample_count ?? '—'} are included, rounding the count up. Not annualized.`)} /></summary><NativeObservationRisk report={report} language={language} cash={cash} /></details>
        <p className="chart-metadata">{readableTime(stats.start_time_ns).split(' ')[0]} → {readableTime(stats.end_time_ns).split(' ')[0]} <InfoHint label={text('回撤圖區間','Drawdown interval')} body={text('涵蓋保存觀察期間；淡色區與紅點標示幅度最深的最大回撤區間與谷底，右側卡片另顯示持續時間最長的最長回撤期；精確端點見時間與計算。','Covers the saved observation period. Shading and marker highlight the deepest maximum drawdown episode and trough; the side card shows the longest drawdown duration. Exact endpoints remain in Timing and calculation.')} /></p>
        {maxDrawdownSegment && <p className="chart-metadata" data-testid="equity-report-mdd-highlight">{text('最大回撤區間（圖上高亮）','Maximum drawdown (highlighted)')}: {readableTime(maxDrawdownSegment.peak_time_ns).split(' ')[0]} → {text('谷底','Trough')} {readableTime(maxDrawdownSegment.trough_time_ns).split(' ')[0]} ({percent(maxDrawdownSegment.drawdown,null)}) → {maxDrawdownSegment.status==='recovered' && maxDrawdownSegment.recovery_time_ns ? `${text('恢復','Recovery')} ${readableTime(maxDrawdownSegment.recovery_time_ns).split(' ')[0]}` : `${text('觀察至','Observed until')} ${readableTime(maxDrawdownSegment.observed_until_time_ns).split(' ')[0]}`}</p>}
        <details><summary>{text('時間與計算','Timing and calculation')}</summary><p data-testid="equity-report-counts">{text('完整估值列數／展示點','Full valuation rows / display points')}: {report.valuation_row_count} / {report.display_points.length}</p><p className="muted">{text('期初基準點只用作報酬分母與歷史最高淨值的起點，不當作月／年分組的交易日期；不推算缺失期間或年化。','The opening baseline supplies the return denominator and initial highest equity, not a trading date for month/year groups; missing periods and annualization are not inferred.')}</p><p>{text('觀察時間','Observation times')}: {time(stats.start_time_ns)} → {time(stats.end_time_ns)}</p>{maxDrawdownSegment && <p data-testid="equity-report-mdd-timing">{text('最大回撤區間','Maximum drawdown interval')}: {time(maxDrawdownSegment.peak_time_ns)} → {text('谷底','Trough')} {time(maxDrawdownSegment.trough_time_ns)} ({percent(maxDrawdownSegment.drawdown,null)}) → {maxDrawdownSegment.status==='recovered' ? maxDrawdownSegment.recovery_time_ns ? time(maxDrawdownSegment.recovery_time_ns) : '—' : time(maxDrawdownSegment.observed_until_time_ns)}</p>}<p>{text('最長回撤期','Longest drawdown')}: {readableRecoveryDuration(stats.longest_observed_duration_ns,language)} ({stats.longest_observed_duration_ns} ns)</p>{longestSegment && <p>{time(longestSegment.peak_time_ns)} → {longestSegment.status==='recovered' ? longestSegment.recovery_time_ns ? time(longestSegment.recovery_time_ns) : '—' : longestSegment.observed_until_time_ns ? time(longestSegment.observed_until_time_ns) : '—'}</p>}</details>
        {report.display_points.length ? <div data-testid="equity-report-drawdown"><DrawdownChart language={language} timeLabel={text('估值時間（UTC）','Valuation time (UTC)')}
          x={report.display_points.map(point=>time(point.observation_time_ns))} y={report.display_points.map(point=>point.drawdown)}
          hoverText={report.display_points.map(point=>`${escapePlotlyText(point.session_label)}<br>${escapePlotlyText(amount(point.equity_atoms))}<br>${escapePlotlyText(point.drawdown_reason ?? '')}`)}
          range={maxDrawdownSegment ? [time(maxDrawdownSegment.peak_time_ns),time(maxDrawdownSegment.recovery_time_ns ?? maxDrawdownSegment.observed_until_time_ns)] : undefined}
          trough={maxDrawdownSegment ? {x:time(maxDrawdownSegment.trough_time_ns),y:maxDrawdownSegment.drawdown,text:`${escapePlotlyText(text('最大回撤谷底','Maximum drawdown trough'))}<br>${escapePlotlyText(readableTime(maxDrawdownSegment.trough_time_ns).split(' ')[0])}<br>${escapePlotlyText(percent(maxDrawdownSegment.drawdown,null))}`} : undefined}
          onRendered={()=>setRenderedReport(report)} onError={()=>setFailedReport(report)} /></div> : null}
        </div>
        <details className="analysis-group" data-testid="equity-report-recovery-details"><summary>{text('恢復時間明細','Recovery duration details')}</summary>
        <h3>{text('回撤恢復時間','Drawdown recovery time')} <InfoHint label={text('回撤恢復時間','Drawdown recovery time')} body={text('從帳戶淨值前高起，計算回到該高點所需的時間。尚未恢復的區間只記錄已經過的時間；P75、P90 使用全部已恢復區間，按最近順位取值。','Time from an equity peak to regaining that peak. Open periods show elapsed time only. P75 and P90 use all recovered periods with nearest-rank ordering.')} /></h3>
        <div className="metric-grid metric-grid-tight">
          <div className="metric-card compact"><div className="metric-label">{labelHelp(text('恢復時間 P75','Recovered duration P75'),riskHelp(text('已恢復區間中，約四分之三在此時間內恢復前高；不含尚未恢復區間。','Recovered duration P75; see original records for the saved definition.'),stats.recovered_duration_p75_ns,stats.recovery_percentile_reason))}</div><ReportDurationValue value={stats.recovered_duration_p75_ns} language={language} testId="equity-report-recovery-p75" /></div>
          <div className="metric-card compact"><div className="metric-label">{labelHelp(text('恢復時間 P90','Recovered duration P90'),riskHelp(text('已恢復區間中，約九成在此時間內恢復前高；不含尚未恢復區間。','Recovered duration P90; see original records for the saved definition.'),stats.recovered_duration_p90_ns,stats.recovery_percentile_reason))}</div><ReportDurationValue value={stats.recovered_duration_p90_ns} language={language} testId="equity-report-recovery-p90" /></div>
        </div>

        <p className="chart-metadata" data-testid="equity-report-recovery-counts">{text('回撤／已恢復','Drawdowns / recovered')}: {stats.recovery_segment_count} / {stats.recovered_segment_count}</p>
        <p data-testid="equity-report-recovery-omitted">{text("顯示最長的最多 20 段；未列出段數","Up to 20 longest periods shown; others omitted")}: {report.recovery_segments_omitted_count}</p>
        <div className="data-table-wrap" style={{maxHeight:'28rem',overflow:'auto'}}><table className="data-table recovery-timeline-table"><thead><tr><th>{text('前高時間','Peak time')}</th><th>{text('恢復／觀察終點','Recovery / observed end')}</th><th>{text('持續時間','Duration')}</th><th>{text('狀態','Status')}</th></tr></thead><tbody>{report.recovery_segments.map(segment=><tr key={segment.peak_row_index}><td title={time(segment.peak_time_ns)+' · '+segment.peak_time_ns+' ns'}>{ledgerDisplayValue('observation_time_ns',segment.peak_time_ns,account.scales,language).split(' ')[0]}</td><td title={time(segment.status==='open'?segment.observed_until_time_ns:segment.recovery_time_ns??'')}>{segment.status === 'open' ? ledgerDisplayValue('observation_time_ns',segment.observed_until_time_ns,account.scales,language).split(' ')[0] : segment.recovery_time_ns ? ledgerDisplayValue('observation_time_ns',segment.recovery_time_ns,account.scales,language).split(' ')[0] : '—'}</td><td title={segment.duration_ns+' ns'}>{readableRecoveryDuration(segment.duration_ns,language)}</td><td><span className="semantic-badge">{segment.status === 'open' ? text('尚未恢復','Open') : text('已恢復','Recovered')}</span></td></tr>)}</tbody></table></div>
        </details>
        <h3>{text('月度報酬','Monthly returns')} <InfoHint label={text('月度報酬範圍','Monthly return coverage')} body={text('每格沿用保存報告的報酬，只涵蓋格內列出的首末交易日期。＊表示局部期間，尚未證明完整日曆月覆蓋。缺月留空；日期與淨值可在下方明細查看。','Each cell uses the saved report return and covers only its listed first and last trading dates. * marks partial coverage, not a verified full calendar month. Missing months stay blank; dates and equity remain in the details below.')} /></h3>
        {report.months.length ? <div data-testid="equity-report-monthly-heatmap"><MonthlyReturnHeatmap language={language} years={monthlyCalendar.years} months={monthLabels} values={monthlyCalendar.z}
          labels={monthlyCalendar.cells.map(row=>row.map(period=>period && period.simple_return !== null ? percent(period.simple_return,period.reason)+'＊' : ''))}
          hover={monthlyCalendar.cells.map(row=>row.map(period=>period ? `${escapePlotlyText(period.period)}<br>${escapePlotlyText(percent(period.simple_return,period.reason))}<br>${escapePlotlyText(text('局部期間','Partial period'))}<br>${escapePlotlyText(period.first_session_label)} → ${escapePlotlyText(period.last_session_label)}` : ''))}
          onRendered={()=>setRenderedMonths(report)} onError={()=>setFailedReport(report)} /></div>
          : <p>{text('沒有已保存月份。','No saved months.')}</p>}
        <h3>{labelHelp(text('年度觀察','Annual observations'),text('只涵蓋已觀察區間，未證明完整年度；日期可在表格提示及進階來源查看。','Observed coverage only; a complete year is not verified. Dates remain in table hints and advanced sources.'))}</h3>
        <div className="data-table-wrap" style={{maxHeight:'24rem',overflow:'auto'}}><table className="data-table annual-observation-summary" data-testid="equity-report-year-summary"><thead><tr><th>{text('年份','Year')}</th><th>{text('報酬','Return')}</th><th>{text('觀察筆數','Observations')}</th></tr></thead><tbody>{report.years.map(period=><tr key={period.period} title={period.first_session_label+' → '+period.last_session_label}><td>{period.period}</td><td title={period.reason??undefined} className={metricTone('total_return',period.simple_return)}>{percent(period.simple_return,period.reason)}</td><td>{period.observation_count}</td></tr>)}</tbody></table></div>
        <details data-testid="equity-report-period-details"><summary>{text('月年資料明細','Month and year source rows')}</summary>
        {([['months',text('月度觀察區間','Monthly observed periods')],['years',text('年度觀察區間','Yearly observed periods')]] as const).map(([key,title])=><div key={key} data-testid={'equity-report-'+key}>
          <h3>{title}</h3>
          <div className="data-table-wrap" style={{maxHeight:'28rem',overflow:'auto'}}><table className="data-table"><thead><tr><th>{text('期間／覆蓋','Period / coverage')}</th><th>{text('交易日期','Trading dates')}</th><th>{text('基準淨值','Baseline equity')} ({equityUnit})</th><th>{text('期末淨值','Ending equity')} ({equityUnit})</th><th>{text('簡單報酬','Simple return')}</th></tr></thead><tbody>{report[key].map(period=><tr key={period.period}><td>{period.period}<br />{text('觀察區間／非完整期間','observed / partial')}</td><td>{period.first_session_label} → {period.last_session_label}<br />{period.observation_count} {text('筆','rows')}</td><td title={exactPerpetualAmount(period.baseline_equity_atoms,account.scales.money_scale)}>{displayDecimal(exactPerpetualAmount(period.baseline_equity_atoms,account.scales.money_scale))}</td><td title={exactPerpetualAmount(period.ending_equity_atoms,account.scales.money_scale)}>{displayDecimal(exactPerpetualAmount(period.ending_equity_atoms,account.scales.money_scale))}</td><td title={period.reason??undefined} className={metricTone('total_return',period.simple_return)}>{percent(period.simple_return,period.reason)}</td></tr>)}</tbody></table></div>
          {!report[key].length ? <p>{text('沒有已觀察期間。','No observed periods.')}</p> : null}
        </div>)}
        </details>
      </> : null}

    </div>
  </SectionCard>
}

export function readableUtcRange(start: string, end: string): string {
  const utcDate = (value: string) => {
    if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|\+00:00)$/.test(value)) return null
    const parsed = new Date(value)
    return Number.isFinite(parsed.getTime()) && parsed.toISOString().slice(0, 10) === value.slice(0, 10) ? value.slice(0, 10) : null
  }
  const first = utcDate(start), last = utcDate(end)
  return first && last ? `${first} → ${last} (UTC)` : `${start} → ${end}`
}

function PerpetualSourceCostCard({ detail, runId, language }: { detail: PerpetualDetail; runId: string; language: 'en' | 'zh-Hant' }) {
  const text = (chinese: string, english: string) => language === 'zh-Hant' ? chinese : english
  const notProvided = text('未提供', 'Not provided')
  const declared = (value: unknown) => typeof value === 'string' && value ? value : notProvided
  const number = (value: unknown) => typeof value === 'number' && Number.isFinite(value) ? value.toFixed(2) : '—'
  const count = (value: unknown) => typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? String(value) : '—'
  const boolean = (value: unknown) => value === true ? text('是', 'Yes') : value === false ? text('否', 'No') : notProvided
  const source = detail.source_audit as any
  const audit = source?.available === true && ((source.scope === 'run' && source.run_id === runId) || (source.scope === 'parent_source' && source.child_run_id === runId && typeof source.run_id === 'string'))
    && source.audit && Array.isArray(source.input_sources) && Array.isArray(source.warnings) ? source : null
  const complete = audit?.lineage_status === 'complete' && audit.audit.audit_available === true
  const coverageHelp = text('來源檢查屬這次回測批次，不能證明每個參數組合完整覆蓋或沒有前視資料。缺值率為零也不能代替完整檢查。', 'Source checks cover this run, not certified candidate coverage or absence of lookahead. Zero missing values do not replace a complete audit.')
    + (complete ? '' : text('未提供完整性檢查；行數和缺值率不證明全期間齊全。', ' A complete coverage audit is missing; row counts and missing-value rates do not establish full-period coverage.'))
  const model = detail.execution_spec
  const currency = model.account.identity.base_currency
  const amount = (value: unknown) => {
    const formatted = exactPerpetualAmount(value, model.account.scales.money_scale)
    return formatted === '—' ? '—' : displayDecimal(formatted)
  }
  return <SectionCard captureId={detail.result_materialization === 'summary_only' ? undefined : 'perpetual_source_cost'}
    {...captureStatus(false,Boolean(source?.available && !audit),source?.available ?? false,Boolean(audit),source && !source.available ? source.reason : 'source_audit_not_generated')}
    title={text('資料與交易成本', 'Data and trading costs')}>
    <div data-testid="perpetual-source-cost" style={{minWidth:0,overflowWrap:'anywhere'}}>
      <div className="source-health-panel" data-testid="source-health-status">
        {!source || source.available === false ? <p data-testid="perpetual-source-unavailable">{labelHelp(text('未提供保存來源檢查；資料完整性尚未確認。','Saved source checks are missing; data completeness is unverified.'),coverageHelp)}</p>
          : !audit ? <p className="page-error" role="alert" data-testid="perpetual-source-error">{labelHelp(text('無法核對來源；資料完整性尚未確認。','Source verification failed; data completeness is unverified.'),coverageHelp)}</p>
          : <>
            {audit.scope === 'parent_source' && <p className="muted">{text('來源檢查屬已核對的 WFA 父執行：','Source audit belongs to the verified WFA parent run: ')} {audit.run_id}</p>}
            <p data-testid={complete ? 'perpetual-source-complete' : 'perpetual-source-partial'}>{labelHelp(complete ? text('已提供完整性檢查','Completeness checks supplied') : audit.scope === 'parent_source' ? text('已核對父來源；未提供完整性檢查','Parent source verified; completeness checks not provided') : text('資料完整性待核對','Data completeness unverified'),coverageHelp)}</p>
            <SummaryCards items={[
              [text('保存行數','Saved rows'),count(audit.audit.row_count)],
              [text('重複時間','Duplicate timestamps'),count(audit.audit.duplicate_timestamp_count)],
              [labelHelp(text('缺值比率','Missing ratio'),text('沿用保存來源的缺值比率；未提供完整性檢查時，不能據此判定資料完整。','Saved missing-value ratio; without a complete coverage audit this cannot certify data health.')),typeof audit.audit.missing_ratio==='number'?(audit.audit.missing_ratio*100).toFixed(2)+'%':notProvided,String(audit.audit.missing_ratio)],
            ]}/>
            <div className="source-provider-list">{audit.input_sources.map((item: {provider?: string | null; symbols?: string[]; requested_start?: string | null; requested_end?: string | null},index: number)=><p key={index}>{declared(item.provider)} · {item.symbols?.join(', ')||notProvided}{item.requested_start && item.requested_end ? ' · '+readableUtcRange(item.requested_start,item.requested_end) : ''}</p>)}</div>
            {audit.warnings.length ? <p className="result-status-note" data-testid="source-warning-summary">{text('來源警示','Source warnings')}: {audit.warnings.length} {text('項，請查看來源紀錄','; see source records')}</p> : null}
          </>}

      </div>
      <details className="result-audit-details" data-testid="perpetual-simulation-cost"><summary>{text('模擬假設與費率','Simulation assumptions and rates')}</summary><div data-testid="perpetual-assumptions">
        <p>{text('訊號可用後，在其後符合條件的開盤成交；成交量限制採用當時已完成的歷史成交量。','Orders use an eligible later open after signal availability, with capacity from completed historical volume.')}</p>
        <SummaryCards items={[
          [labelHelp(text('費率（bps）','Fee rate (bps)'),text('基點（bps）為萬分之一；這是模擬設定，實際費用見下方帳本。','One basis point is one ten-thousandth; this is a simulation setting, while settled fees appear below.')),number(model.cost.fee?.notional_bps)],
          [text('每筆固定費','Fixed fee')+' ('+currency+')',amount(model.cost.fee?.fixed_fee)],
          [text('滑點假設（bps）','Slippage assumption (bps)'),number(model.cost.slippage.bps)],
          [text('初始保證金（bps）','Initial margin (bps)'),number(model.account.initial_margin_bps)],
          [text('維持保證金（bps）','Maintenance margin (bps)'),number(model.account.maintenance_margin_bps)],
        ]}/>
        <p>{text('滑點是執行價格假設，不另作結算費用。','Slippage is an execution-price assumption, not another settled fee.')}</p>
        <p data-testid="liquidation-policy-summary">{model.liquidation_policy==='reject_unsupported.v1' ? text('未模擬強平成交；需要強平的回測會被拒絕。','Liquidation fills are not modeled; runs requiring liquidation are rejected.') : declared(model.liquidation_policy)}</p>
      </div></details>
      <details className="result-audit-details" data-testid="perpetual-ledger-cost">
        <summary>{labelHelp(text('帳戶成本與結果','Account costs and results'),text('所選參數組合帳本已保存的累計金額。資金費淨額包含收取與支付；滑點已反映在成交價格。','Saved cumulative ledger amounts. Net funding includes receipts and payments; slippage is reflected in fill prices.'))}</summary>
        <div className="metric-grid metric-grid-tight">{[
          ['fees', text('累計手續費', 'Cumulative fees')], ['funding_net', text('資金費淨額', 'Funding net')],
          ['wallet', text('終值現金餘額', 'Terminal wallet')], ['equity', text('終值帳戶淨值', 'Terminal equity')],
        ].map(([key, label]) => <div className="metric-card compact" key={key}>
          <div className="metric-label">{label}</div><strong className="metric-value metric-value-small" title={exactPerpetualAmount(detail.summary.terminal[key],model.account.scales.money_scale)}>{amount(detail.summary.terminal[key])}</strong><span> {currency}</span>
        </div>)}</div>

      </details>
    </div>
  </SectionCard>
}

export function NativePricePanel({ runId, candidateId, language, onFill, kind='perpetual' }: {
  runId: string; candidateId: string; language: 'en' | 'zh-Hant'; onFill?: (id: string) => void; kind?: 'perpetual' | 'cash'
}) {
  const text = (chinese: string, english: string) => language === 'zh-Hant' ? chinese : english
  const [display, setDisplay] = useState<{mode:'candlestick'|'line';markersVisible:boolean}|null>(null)
  const [selectedFill,setSelectedFill]=useState<string|null>(null)
  const cash=kind==='cash', prefix=cash?'cash':'perpetual'
  const [priceSelection,setPriceSelection]=useState<{run:string;candidate:string;symbol:string}|null>(null)
  const priceSymbol=priceSelection?.run===runId && priceSelection.candidate===candidateId?priceSelection.symbol:undefined
  const query = useQuery({ queryKey: [prefix+'-price-chart', runId, candidateId, priceSymbol],
    queryFn: async ({ signal }) => {
      const result = await (cash?api.cashPriceChart(runId,candidateId,signal,priceSymbol):api.perpetualPriceChart(runId,candidateId,signal))
      if ('available' in result && result.available === false) return result
      if (!('price_chart' in result) || result.schema_version !== 'plot_bundle.v1' || result.chart_type !== (cash?'cash_spot_price':'perpetual_price')
        || result.run_id !== runId || result.price_chart?.candidate_id !== candidateId
        || cash && priceSymbol && result.price_chart.instrument!==priceSymbol
        || !Array.isArray(result.price_chart.bars) || !Array.isArray(result.price_chart.markers)
        || result.price_chart.bars.length !== result.price_chart.displayed_bar_count
        || result.price_chart.markers.length !== result.price_chart.displayed_fill_count
        || result.price_chart.bars.length>2000 || result.price_chart.markers.length>6000
        || result.price_chart.displayed_fill_count>result.price_chart.original_fill_count
        || result.price_chart.bars.reduce((sum,bar)=>sum+bar.source_row_count,0)!==result.price_chart.original_bar_count
        || new Set(result.price_chart.markers.map(marker=>marker.fill_id)).size!==result.price_chart.markers.length
        || cash && (typeof result.axes?.y!=='string' || !/^Raw tradable price \([^()]+\)$/.test(result.axes.y))
        || !result.price_chart.bars.every(bar=>[bar.open,bar.high,bar.low,bar.close].every(Number.isFinite))) throw new Error('Invalid PlotBundle identity or shape')
      return result
    }, retry: false, staleTime: Infinity, gcTime: 0, refetchOnWindowFocus: false, refetchOnReconnect: false })
  const chart = query.data && 'price_chart' in query.data ? query.data.price_chart : null
  const dense = Boolean(chart && chart.displayed_fill_count > 300)
  const {mode,markersVisible} = display ?? {mode:dense?'line' as const:'candlestick' as const,markersVisible:!dense}
  useEffect(() => {
    if (chart) setDisplay(current => current ?? {mode:dense?'line':'candlestick',markersVisible:!dense})
  }, [chart,dense])
  const selected=chart?.markers.find(marker=>marker.fill_id===selectedFill)
  const sourceAxis=cash && query.data && 'axes' in query.data?query.data.axes.y:''
  const currency=/^Raw tradable price \(([^()]+)\)$/.exec(sourceAxis)?.[1]
  const axisLabel=cash?text('市場價格','Market price')+' ('+currency+')':chart?.instrument
  const priceLabel=(value:number)=>cash?value.toFixed(2):String(value)
  const [renderedChart,setRenderedChart] = useState<unknown>(null)
  const [failedChart,setFailedChart] = useState<unknown>(null)
  const time = (ns: string) => {
    try { return new Date(Number(BigInt(ns) / 1000000n)).toISOString() } catch { return ns }
  }
  const escape = (value: string) => value.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
  const categories = cash?[text('模擬買入成交','Simulated buy fills'),text('模擬賣出成交','Simulated sell fills'),text('其他','Other'),text('其他','Other')]:[text('開倉', 'Open'), text('平倉', 'Close'), text('同時開平', 'Open and close'), text('其他', 'Other')]
  const category = (marker: PerpetualPriceMarker) => cash?(marker.side.toLowerCase()==='buy'?0:marker.side.toLowerCase()==='sell'?1:3):marker.open_cycle_id && marker.close_cycle_id ? 2 : marker.open_cycle_id ? 0 : marker.close_cycle_id ? 1 : 3
  const traces: any[] = chart ? [{
    type: mode === 'candlestick' ? 'candlestick' : 'scatter', mode: 'lines', name: chart.instrument,
    x: chart.bars.map(bar => time(bar.end_time_ns)),
    ...(mode === 'candlestick' ? { open: chart.bars.map(bar => bar.open), high: chart.bars.map(bar => bar.high),
      low: chart.bars.map(bar => bar.low), close: chart.bars.map(bar => bar.close) } : { y: chart.bars.map(bar => bar.close) }),
    text: chart.bars.map(bar => `${bar.start_time_ns} → ${bar.end_time_ns}<br>OHLC: ${[bar.open,bar.high,bar.low,bar.close].map(priceLabel).join(' / ')}<br>${text('原始柱數', 'Source bars')}: ${bar.source_row_count}`),
    hoverinfo: 'text',
  }] : []
  if (chart && markersVisible) categories.forEach((name, index) => {
    const markers = chart.markers.filter(marker => category(marker) === index)
    if (!markers.length) return
    traces.push({ type: 'scatter', mode: 'markers', name, x: markers.map(marker => time(marker.event_time_ns)),
      y: markers.map(marker => Number(exactPerpetualAmount(marker.price_atoms, chart.price_scale))),
      customdata: markers.map(marker => marker.fill_id),
      text: markers.map(marker => cash ? escape(`${name}\n${shortTrackingId(marker.fill_id)}\n${time(marker.event_time_ns)}\n${displayDecimal(exactPerpetualAmount(marker.price_atoms, chart.price_scale))} ${currency}\n${marker.side}`).replace(/\n/g, '<br>') : escape(`${name}\n${shortTrackingId(marker.fill_id)}\n${marker.event_time_ns}\n${cash?displayDecimal(exactPerpetualAmount(marker.price_atoms, chart.price_scale)):exactPerpetualAmount(marker.price_atoms, chart.price_scale)}\n${marker.side}\nopen_cycle_id: ${marker.open_cycle_id ?? '—'}\nclose_cycle_id: ${marker.close_cycle_id ?? '—'}\ncycle_id: ${marker.cycle_id ?? '—'}`).replace(/\n/g, '<br>')),
      marker: { size: 10, symbol: ['triangle-up', 'triangle-down', 'diamond', 'circle'][index], color: ['#2de2e6', '#e8b97d', '#b49cf4', '#94a3b8'][index] }, hovertemplate: '%{text}<extra></extra>' })
  })
  return <SectionCard captureId={cash?'cash_spot_price':'perpetual_price'}
    {...captureStatus(query.isFetching,Boolean(query.error || chart && failedChart === chart),query.data && 'available' in query.data ? false : chart ? chart.bars.length > 0 : undefined,
      Boolean(chart && renderedChart === chart),query.data && 'reason' in query.data ? query.data.reason : chart && !chart.bars.length ? 'no_price_bars' : 'price_chart_invalid')}
    title={text('價格與成交','Price and fills')} actions={<InfoHint label={text('價格與成交','Price and fills')} body={cash?text('封存原始報價，非策略調整價；點選成交標記查看成交資料。','Sealed raw quotes, not adjusted decision prices; click a fill marker to view the fill.'):text("同一參數組合的已核驗保存來源；點成交標記定位已保存成交。","Verified saved source for this candidate; click a fill marker to locate its saved record.")} />}>
    <div data-testid={prefix+'-price-panel'}>

      {query.isFetching ? <p className="inline-loading">{text('載入價格與成交…', 'Loading price and fills…')}</p> : null}
      {query.error ? <p role="alert" className="page-error" data-testid={prefix+'-price-error'}>{text('價格與成交對照圖暫時無法載入，請稍後重試。','The price and fill comparison could not be loaded; please try again later.')}</p> : null}

      {query.data && 'available' in query.data ? <p data-testid={prefix+'-price-unavailable'}>{query.data.reason === 'unsupported_multi_instrument_price_chart'
        ? text('這份多標的回測沒有可供疊加成交點的單一價格圖；帳戶淨值和成交紀錄仍可查看。', 'This multi-asset backtest has no single price chart for trade markers. Account equity and trade records remain available.')
        : <>{query.data.reason==='stock_split_price_chart_not_supported'?text('此來源含拆股，暫不提供價格對照圖；淨值與成交仍可查看。','This source includes a stock split; the price comparison is not supported. NAV and fills remain available.'):query.data.reason==='unsupported_multi_instrument_price_chart'?text('此結果含多個標的，暫不提供單一標的價格對照圖；淨值與成交仍可查看。','This result contains multiple instruments; the single-instrument price comparison is unavailable. NAV and fills remain available.'):query.data.reason==='unsupported_price_basis'?text('此價格來源不符合目前價格圖支援的報價方式，暫不顯示對照圖。','This price basis is not supported by the current chart; the comparison is unavailable.'):text('這份結果未提供可核驗的價格來源，故不顯示價格與成交對照圖。','Verified price data is unavailable; the price and fill comparison is not shown.')} <InfoHint label={text('價格來源限制','Price source limits')} body={text('圖表需要可核對的原始報價與成交來源；含拆股來源尚未完成圖表所需的股數單位還原核對。每次只顯示所選標的，不疊加不同標的的價格。調整價不能代替原始報價，這些限制不會改變已保存的帳戶績效。','The chart requires verified raw quotes and fills. Split sources need chart-specific historical share-unit verification. Each view shows one selected instrument; prices from different instruments are not overlaid. Adjusted prices cannot replace raw quotes; these limits do not change saved account performance.')} /></>}</p> : null}
      {chart ? <>
        <div className="chart-toolbar">
          {cash && query.data && 'instruments' in query.data && Array.isArray(query.data.instruments) && query.data.instruments.length>1 && <label>{text('標的','Instrument')} <select className="text-input text-input-compact" aria-label={text('價格圖標的','Price chart instrument')} value={chart?.instrument ?? priceSymbol ?? (query.data as {selected_instrument?:string}).selected_instrument} onChange={event=>{setPriceSelection({run:runId,candidate:candidateId,symbol:event.target.value});setSelectedFill(null)}}>{query.data.instruments.map(symbol=><option key={symbol} value={symbol}>{symbol}</option>)}</select></label>}
          <select className="text-input text-input-compact" aria-label={text('價格圖樣式', 'Price chart style')} data-testid={prefix+'-price-mode'} value={mode} onChange={event => setDisplay({mode:event.target.value as typeof mode,markersVisible})}>
            <option value="candlestick">{text('OHLC K 線', 'OHLC candles')}</option><option value="line">{text('收盤線', 'Close line')}</option>
          </select>
          <label><input type="checkbox" data-testid={prefix+'-price-markers-toggle'} checked={markersVisible} onChange={event => setDisplay({mode,markersVisible:event.target.checked})} /> {text('顯示成交', 'Show fills')}</label>
          <span className="chart-metadata" data-testid={prefix+'-price-counts'}>{axisLabel} · {text('全期間','Full period')} <InfoHint label={text('價格圖顯示','Price chart display')} body={text(`K 線 ${chart.original_bar_count.toLocaleString(language)} → ${chart.displayed_bar_count.toLocaleString(language)}；成交 ${chart.original_fill_count.toLocaleString(language)} → 最多顯示 ${chart.displayed_fill_count.toLocaleString(language)}。K 線按全段合併，成交數不隨標記開關改變；關閉標記不代表沒有成交。`,`Bars ${chart.original_bar_count.toLocaleString(language)} → ${chart.displayed_bar_count.toLocaleString(language)}; fills ${chart.original_fill_count.toLocaleString(language)} → up to ${chart.displayed_fill_count.toLocaleString(language)} displayed. Bars aggregate the full range. Fill counts do not change with the marker toggle; hidden markers do not mean missing fills.`)} /></span>
        </div>

        {!chart.original_fill_count ? <p data-testid={prefix+'-price-no-fills'}>{text('此參數組合沒有模擬成交。', 'This parameter set has no simulated fills.')}</p> : null}
        <div data-testid={prefix+'-price-chart'}><Plot onInitialized={()=>setRenderedChart(chart)} onUpdate={()=>setRenderedChart((current: unknown)=>current === chart ? current : chart)} onError={()=>setFailedChart(chart)} data={traces} layout={makeChartLayout({ xTitle: text('時間（UTC）', 'Time (UTC)'), yTitle: axisLabel, ...(cash?{yaxis:{tickformat:'.2f'}}:{}), xaxis: { type: 'date', rangeslider: { visible: false } }, legend: { orientation: 'h' } })}
          config={plotConfig} className="plot-card" useResizeHandler style={{width:'100%',height:'400px'}}
          onClick={(event: any) => { const id = event.points?.[0]?.customdata; if (typeof id === 'string' && chart.markers.some(marker => marker.fill_id === id)) {if(cash)setSelectedFill(id);else onFill?.(id)} }} /></div>
        {cash && selected?<div data-testid="cash-price-selected-fill"><h3>{text("所選成交","Selected fill")}</h3><TrackingId value={selected.fill_id} language={language}/><p title={selected.event_time_ns}>{time(selected.event_time_ns)} · {ledgerValueLabel('side',selected.side,language)} · {displayDecimal(exactPerpetualAmount(selected.price_atoms,chart.price_scale))}</p></div>:null}
      </> : null}
    </div>
  </SectionCard>
}

function cycleQueryFromInputs(inputs: typeof emptyCycleInputs, scale: number): { query: PerpetualCycleQuery; error?: 'amount' | 'date' } {
  const query: PerpetualCycleQuery = {}
  const i64 = (value: bigint) => {
    if (value < -(2n ** 63n) || value >= 2n ** 63n) throw new Error('i64 range')
    return value.toString()
  }
  if (inputs.side === 'long' || inputs.side === 'short') query.side = inputs.side
  if (inputs.completed) query.completed = inputs.completed === 'true'
  if (inputs.sort !== 'native') query.sort_by = inputs.sort as PerpetualCycleQuery['sort_by']
  try {
    for (const key of ['from', 'to'] as const) {
      if (!inputs[key]) continue
      const value = inputs[key]
      if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) throw new Error('date format')
      const date = new Date(value + 'T00:00:00.000Z')
      if (!Number.isFinite(date.getTime()) || date.toISOString().slice(0, 10) !== value) throw new Error('invalid date')
      const ns = BigInt(date.getTime()) * 1000000n + (key === 'to' ? 86400000000000n - 1n : 0n)
      query[key === 'from' ? 'entry_from_ns' : 'entry_to_ns'] = i64(ns)
    }
    if (query.entry_from_ns !== undefined && query.entry_to_ns !== undefined && BigInt(query.entry_from_ns) > BigInt(query.entry_to_ns)) throw new Error('date order')
  } catch { return { query: {}, error: 'date' } }
  try {
    const value = inputs.minimum.trim()
    if (value) {
      const match = value.length <= 64 ? /^(-?)([0-9]+)(?:\.([0-9]+))?$/.exec(value) : null
      if (!match || !Number.isInteger(scale) || scale < 0 || scale > 18 || (match[3]?.length ?? 0) > scale) throw new Error('amount format')
      query.min_net_realized_atoms = i64(BigInt(match[1] + match[2] + (match[3] ?? '').padEnd(scale, '0')))
    }
  } catch { return { query: {}, error: 'amount' } }
  return { query }
}

type PerpetualSections = Record<'background' | 'equity' | 'price' | 'sourceCost' | 'marketReference' | 'tradeQuality' | 'equityReport' | 'ledger', ReactNode>

// Native blocks; BacktestsPage owns the single detail-page layout.
export function PerpetualBacktestSections({ runId, candidateId, detail, language, children, tradeSummary, screenshotCapture }: {
  runId: string; candidateId: string; detail: PerpetualDetail; language: 'en' | 'zh-Hant'
  children: (sections: PerpetualSections) => ReactNode
  tradeSummary?: ReactNode
  screenshotCapture?: boolean
}) {
  const benchmark = useNativeBenchmark(detail,runId,candidateId)
  const pair = benchmark.valid && benchmark.report?.available ? benchmark.report : null
  const benchmarkVisible = useAppStore(state=>state.benchmarkVisible)
  const setBenchmarkVisible = useAppStore(state=>state.setBenchmarkVisible)
  const zh = language === 'zh-Hant'
  const queryClient = useQueryClient()
  const text = (chinese: string, english: string) => zh ? chinese : english
  const [section, setSection] = useState<PerpetualSection>('perpetual_fills')
  const [recordsOpen,setRecordsOpen] = useState(Boolean(screenshotCapture))
  const [pagination, setPagination] = useState<{ identity: string; cursor?: string; history: Array<string | undefined> }>({ identity: '', history: [] })
  const [equityScale, setEquityScale] = useState<'linear' | 'log'>('linear')
  const [pageSize, setPageSize] = useState(50)
  const [selected, setSelected] = useState<Record<string, unknown> | null>(null)
  const [filter, setFilter] = useState<{ orderId?: string; cycleId?: string; fillId?: string; timeNs?: string }>({})
  const [cycleInputs, setCycleInputs] = useState(emptyCycleInputs)
  const cycleRequest: ReturnType<typeof cycleQueryFromInputs> = section === 'perpetual_trade_cycles'
    ? cycleQueryFromInputs(cycleInputs, detail.execution_spec.account.scales.money_scale) : { query: {} }
  const queryIdentity = JSON.stringify([runId, candidateId, detail.result_materialization, section, pageSize, filter,
    section === 'perpetual_trade_cycles' ? cycleInputs : null, cycleRequest.query])
  const cursor = pagination.identity === queryIdentity ? pagination.cursor : undefined
  const cursorHistory = pagination.identity === queryIdentity ? pagination.history : []
  const setCursor = (nextCursor: string | undefined) => setPagination({ identity: queryIdentity, cursor: nextCursor, history: [] })
  useEffect(() => {
    setPagination({ identity: queryIdentity, history: [] })
    setSelected(null)
  }, [queryIdentity])
  const query = useQuery({ queryKey: ['perpetual-page', queryIdentity, cursor],
    queryFn: ({ signal }) => api.perpetualDetailPage(runId, candidateId, section, { cursor, pageSize, ...filter, ...cycleRequest.query, signal }),
    retry: (count, error) => !(error instanceof AppApiError && error.status === 409) && count < 3,
    staleTime: 60000, gcTime: 0, enabled:!memberEmbed && detail.result_materialization !== 'summary_only' && !cycleRequest.error })
  const seriesQuery = useQuery({
    queryKey: ['perpetual-equity-report', runId, candidateId],
    queryFn: ({ signal }) => api.perpetualEquityReport(runId, candidateId, signal),
    staleTime: 60000, gcTime: 0, enabled: detail.result_materialization !== 'summary_only', retry:false,
  })
  const equitySeries = useMemo(() => {
    const report = seriesQuery.data
    const scales = detail.execution_spec.account.scales
    if (!report || report.schema_version !== 'perpetual_equity_report.v1' || !report.available || report.run_id !== runId || report.candidate_id !== candidateId || report.scope !== 'candidate' || report.money_scale !== scales.money_scale || report.currency !== detail.execution_spec.account.identity.base_currency || !report.source_hash || !/^(?:sha256:)?[a-fA-F0-9]{64}$/.test(report.source_hash) || !Array.isArray(report.display_points) || report.display_points.length > 2000) return null
    const points = report.display_points
    if (!points.every(point => typeof point.observation_time_ns === 'string' && /^-?\d+$/.test(point.observation_time_ns) && typeof point.equity_atoms === 'string' && /^-?\d+$/.test(point.equity_atoms) && Number.isFinite(Number(exactPerpetualAmount(point.equity_atoms, scales.money_scale))))) return null
    return { backtest_id:candidateId, x:points.map(point => rowValue('observation_time_ns', point.observation_time_ns, scales)), y:points.map(point => Number(exactPerpetualAmount(point.equity_atoms, scales.money_scale))) }
  }, [seriesQuery.data, detail.execution_spec.account, runId, candidateId])
  const [renderedSeries,setRenderedSeries] = useState<unknown>(null)
  const [failedSeries,setFailedSeries] = useState<unknown>(null)
  const seriesValid = Boolean(equitySeries && Array.isArray(equitySeries.x) && Array.isArray(equitySeries.y)
    && equitySeries.x.length === equitySeries.y.length && equitySeries.y.every((value: unknown)=>typeof value === 'number' && Number.isFinite(value)))
  const logAvailable = (!pair || pair.display_points.every(p=>BigInt(p.primary_equity_atoms)>0n && BigInt(p.benchmark_equity_atoms)>0n)) && Boolean(equitySeries?.y.length && equitySeries.y.every((value: unknown) => typeof value === 'number' && Number.isFinite(value) && value > 0))
  const displayedScale = logAvailable ? equityScale : 'linear'
  const indexBasis = seriesQuery.data?.public_value_basis === 'index_base_100'
  const model = detail.execution_spec
  const scales = model.account.scales
  const currency = model.account.identity.base_currency
  const terminal = detail.summary.terminal
  const pageData = cycleRequest.error || query.data?.available === false ? null : query.data
  useEffect(() => {
    if (filter.fillId && section === 'perpetual_fills' && pageData && !query.isFetching) {
      setSelected(pageData.rows.find(row => row.fill_id === filter.fillId) ?? null)
    }
  }, [filter.fillId, section, pageData, query.isFetching])
  const fields: Array<[string, string]> = section === 'perpetual_fills'
    ? [['event_time_ns', text('成交時間（UTC）', 'Fill time (UTC)')], ['fill_id', text('成交編號', 'Fill')], ['side', text('買賣', 'Side')], ['quantity_atoms', text('成交數量', 'Quantity')],
      ['price_atoms', text('成交價格', 'Price')], ['fee_atoms', text('手續費', 'Fee')]]
    : section === 'perpetual_orders' ? [['event_time_ns',text('狀態時間（UTC）','State time (UTC)')],['order_id',text('訂單編號','Order ID')],['side',text('買賣','Side')],
      ['requested_quantity_atoms',text('委託數量','Requested quantity')],['filled_quantity_atoms',text('已成交數量','Filled quantity')],['canceled_quantity_atoms',text('已取消數量','Canceled quantity')],['remaining_quantity_atoms',text('剩餘數量','Remaining quantity')],['state',text('狀態','State')],['reason',text('原因','Reason')]]
    : section === 'perpetual_trade_cycles' ? [['cycle_id',text("交易","Trade")],['instrument',text('商品','Instrument')],['side',text('方向','Direction')],['entry_time_ns',text('開倉時間（UTC）','Entry time (UTC)')],['exit_time_ns',text('平倉時間（UTC）','Exit time (UTC)')],['completed',text('狀態','Status')],['realized_pnl_atoms',text('已實現損益','Realized PnL')],['net_realized_atoms',text('已實現淨損益','Net realized PnL')],['unrealized_pnl_atoms',text('未實現損益','Unrealized PnL')],['total_pnl_atoms',text('總損益','Total PnL')],['fees_atoms',text('手續費','Fees')],['funding_atoms',text('資金費','Funding')]]
    : [['event_time_ns', text("發生時間（UTC）", "Occurrence time (UTC)")], ['observation_time_ns', text('估值時間（UTC）', 'Valuation time (UTC)')],
      ['event_kind', text("紀錄類型", "Record type")], ['session_label', text('日期', 'Date')], ['journal_cursor', text('紀錄順序', 'Order')],
      ['position_quantity_atoms', text('實際持倉', 'Position')], ['equity_atoms', text('帳戶淨值', 'Equity')],
      ['fees_atoms', text('累計手續費', 'Fees')], ['funding_net_atoms', text('資金費淨額', 'Funding net')]]
  const columns = fields.filter(([key]) => pageData?.rows.some(row => key in row))
  if (detail.result_materialization === 'summary_only') return <>{children({
    background: <SectionCard captureId="perpetual_summary_replay" captureState="ready" title={text('已驗證摘要','Verified Summary')}>
    <p>{text('執行模型','Execution model')}: {model.account.identity.instrument} · USDT perpetual · Summary</p>
    <TimingSummary timing={detail.summary.display_timing} language={language} />
    <p>{text('這次只保存摘要。可重播此參數組合，查看逐筆成交；原摘要仍會保留。','This run saved Summary only. Replay this candidate to inspect fills; the original Summary is retained.')}</p>
    <SelectedReplayButton runId={runId} candidateId={candidateId} language={language}
      onComplete={() => {
        for (const k of ['backtest-detail-summary', 'backtest-detail', 'backtest-detail-section', 'perpetual-equity-report', 'perpetual-trade-report', 'account-benchmark-report', 'market-price-reference', 'perpetual-price-chart', 'perpetual-equity-series', 'selected-replay-attempt']) {
          void queryClient.invalidateQueries({ queryKey: [k, runId, candidateId] })
        }
        void queryClient.invalidateQueries({ queryKey: ['perpetual-page'] })
      }} />
  </SectionCard>, equity: null, price: null, ledger: null,
    sourceCost: <PerpetualSourceCostCard detail={detail} runId={runId} language={language} />,
    marketReference: <MarketPriceReferenceCard detail={detail} runId={runId} candidateId={candidateId} language={language} />,
    tradeQuality: <PerpetualTradeQualityCard detail={detail} runId={runId} candidateId={candidateId} language={language} tradeSummary={tradeSummary} />,
    equityReport: <PerpetualEquityReportCard detail={detail} runId={runId} candidateId={candidateId} language={language} />,
  })}</>
  return <>{children({
    background: <SectionCard title={text('帳戶概況', 'Account overview')}>
      {model.account.initial_wallet ? <p>{text('初始資金', 'Initial funds')}: <span title={exactPerpetualAmount(model.account.initial_wallet, scales.money_scale)}>{displayDecimal(exactPerpetualAmount(model.account.initial_wallet, scales.money_scale))}</span> {currency}</p> : null}
      <div className="metric-grid metric-grid-tight">
        {[['wallet', text('現金餘額', 'Wallet')], ['equity', text('帳戶淨值', 'Equity')],
          ['quantity', text('實際持倉', 'Position')], ['fees', text('累計手續費', 'Fees')],
          ['funding_net', text('資金費淨額', 'Funding net')]].map(([key, label]) =>
          <div className="metric-card compact" key={key} data-testid={key === 'quantity' ? 'perpetual-position' : 'perpetual-' + key}>
            <div className="metric-label">{label}</div><strong className="metric-value metric-value-small" title={exactPerpetualAmount(terminal[key], key === 'quantity' ? scales.quantity_scale : scales.money_scale)}>{displayDecimal(exactPerpetualAmount(terminal[key], key === 'quantity' ? scales.quantity_scale : scales.money_scale))}</strong>
            {key !== 'quantity' ? <span> {currency}</span> : null}
          </div>)}
      </div>
      <p>{text('模擬成交', 'Simulated fills')}: {detail.summary.actual_fills}</p>
      <TimingSummary timing={detail.summary.display_timing} language={language} />
      <div className="metric-grid metric-grid-tight" data-testid="perpetual-trade-counts">{([
        ['completed_count', text('已平倉交易', 'Completed trades')],
        ['winning_count', text('獲利交易', 'Winning trades')],
        ['open_count', text('未平倉交易', 'Open trades')],
      ] as const).map(([key, label]) => {
        const value = detail.summary.trade_summary?.available === false ? null : detail.summary.trade_summary?.[key]
        return <div className="metric-card compact" key={key}><div className="metric-label">{label}</div>
          <strong className="metric-value">{typeof value === 'number' && Number.isFinite(value) ? value : text('未提供', 'Not provided')}</strong></div>
      })}</div>
      {!detail.summary.closed_trade_statistics_available ? <p className="muted">{text('交易報酬分佈尚未提供。', 'Trade return distribution is not yet available.')}</p> : null}
    </SectionCard>,
    equity: (    <SectionCard captureId="perpetual_equity_curve"
      {...captureStatus(seriesQuery.isFetching,Boolean(seriesQuery.error || equitySeries && (!seriesValid || failedSeries === equitySeries)),
        equitySeries && seriesValid && equitySeries.y.length ? true : false,Boolean(equitySeries && renderedSeries === equitySeries),'equity_series_not_generated_or_invalid')}
      title={text('全期間資金曲線', 'Full-run equity curve')}
      actions={<div className="inline-actions">{pair ? <BenchmarkToggleButton visible={benchmarkVisible} language={language} onChange={setBenchmarkVisible} /> : null}<select className="text-input text-input-compact" data-testid="perpetual-equity-scale" aria-label={text('資金曲線刻度', 'Equity scale')}
        value={displayedScale} onChange={event => setEquityScale(event.target.value as 'linear' | 'log')}>
        <option value="linear">{text('線性刻度', 'Linear Scale')}</option>
        <option value="log" disabled={!logAvailable}>{text('對數刻度', 'Log Scale')}</option>
      </select></div>}>
      {!logAvailable && !seriesQuery.isFetching ? <p className="muted" data-testid="perpetual-log-unavailable">{text('對數刻度不可用：需要所有顯示淨值均為大於零的有效數值。', 'Log scale unavailable: all displayed equity values must be finite and greater than zero.')}</p> : null}
      {benchmark.error ? <p role="alert" className="page-error">{text("帳戶比較資料未通過核對，暫不顯示基準。","Account comparison data failed verification; the benchmark is not shown.")}</p> : null}
      <div data-testid="perpetual-equity-chart">
        {seriesQuery.isFetching ? <p className="inline-loading">{text('載入資金曲線…', 'Loading equity curve…')}</p> : null}
        {seriesQuery.error ? <p className="page-error">{text('無法讀取資金曲線。', 'Unable to load equity curve.')}</p> : null}
        {equitySeries ? <Plot onInitialized={()=>setRenderedSeries(equitySeries)} onUpdate={()=>setRenderedSeries((current: unknown)=>current === equitySeries ? current : equitySeries)} onError={()=>setFailedSeries(equitySeries)} data={pair ? pairedAccountTraces(pair,scales.money_scale,language,benchmarkVisible) : [{ type: 'scatter', mode: 'lines', name: text('帳戶淨值', 'Account equity'), x: equitySeries.x, y: equitySeries.y }]}
          layout={makeChartLayout({xTitle:text('時間','Time'),yTitle:indexBasis
            ? text('策略淨值指數（起點 100）', 'Strategy Equity Index (Base 100)')
            : text('帳戶淨值','Account equity') + ' (' + currency + ')',yaxis:{type:displayedScale}})}
          config={plotConfig} className="plot-card" useResizeHandler style={{width:'100%',height:'320px'}} />
          : !seriesQuery.isFetching && !seriesQuery.error ? <p>{text('未提供資金曲線。', 'Equity curve not provided.')}</p> : null}
      </div>
    </SectionCard>
),
    price: <NativePricePanel key={JSON.stringify([runId, candidateId])} runId={runId} candidateId={candidateId} language={language}
      onFill={fillId => { setRecordsOpen(true); setSection('perpetual_fills'); setFilter({fillId}); setCursor(undefined); setSelected(null) }} />,
    sourceCost: <PerpetualSourceCostCard detail={detail} runId={runId} language={language} />,
    marketReference: <MarketPriceReferenceCard detail={detail} runId={runId} candidateId={candidateId} language={language} />,
    tradeQuality: <PerpetualTradeQualityCard detail={detail} runId={runId} candidateId={candidateId} language={language} tradeSummary={tradeSummary} />,
    equityReport: <PerpetualEquityReportCard detail={detail} runId={runId} candidateId={candidateId} language={language} />,
    ledger: memberEmbed ? null : <details className="account-records" data-testid="perpetual-account-records" open={recordsOpen} onToggle={event=>setRecordsOpen(event.currentTarget.open)}><summary>{text('帳戶記錄','Account records')}</summary><SectionCard captureId="perpetual_event_detail"
      {...captureStatus(query.isFetching,Boolean(query.error || cycleRequest.error),query.data?.available !== false && pageData ? true : query.data?.available === false ? false : undefined,
        Boolean(pageData),query.data?.available === false ? query.data.reason : 'event_detail_invalid')}
      title={text('逐筆紀錄', "Record details")} actions={<select data-testid="perpetual-family" className="text-input text-input-compact" value={section}
      aria-label={text('紀錄類別', "Record group")} onChange={event => { setSection(event.target.value as PerpetualSection); setCursor(undefined); setSelected(null); setFilter({}) }}>
      <option value="perpetual_orders">{text('訂單記錄', 'Order records')}</option>
      <option value="perpetual_trade_cycles">{text("交易", "Trades")}</option>
      <option value="perpetual_fills">{text('成交紀錄', 'Fills')}</option>
      <option value="perpetual_account_history">{text('帳目變化', 'Account history')}</option>
      <option value="perpetual_valuation_series">{text('資產快照', 'Asset snapshots')}</option>
    </select>} >
      {section === 'perpetual_trade_cycles' ? <>
        <div className="filter-grid trade-table-toolbar" data-testid="perpetual-cycle-controls">
          <label className="muted">{text('方向', 'Direction')}<select className="text-input" data-testid="cycle-side" value={cycleInputs.side} onChange={event => setCycleInputs({...cycleInputs,side:event.target.value})}>
            <option value="">{text('全部方向', 'All directions')}</option><option value="long">{text('多', 'Long')}</option><option value="short">{text('空', 'Short')}</option>
          </select></label>
          <label className="muted">{text('狀態', 'Status')}<select className="text-input" data-testid="cycle-completed" value={cycleInputs.completed} onChange={event => setCycleInputs({...cycleInputs,completed:event.target.value})}>
            <option value="">{text('全部狀態', 'All statuses')}</option><option value="true">{text('已平倉', 'Closed')}</option><option value="false">{text('未平倉', 'Open')}</option>
          </select></label>
          <label className="muted">{text('開倉 UTC 起日', 'Entry UTC from date')}<input className="text-input" data-testid="cycle-entry-from" placeholder="YYYY-MM-DD" value={cycleInputs.from} aria-invalid={cycleRequest.error === 'date'} onChange={event => setCycleInputs({...cycleInputs,from:event.target.value})} /></label>
          <label className="muted">{text('開倉 UTC 迄日（含當日）', 'Entry UTC through date (inclusive)')}<input className="text-input" data-testid="cycle-entry-to" placeholder="YYYY-MM-DD" value={cycleInputs.to} aria-invalid={cycleRequest.error === 'date'} onChange={event => setCycleInputs({...cycleInputs,to:event.target.value})} /></label>
          <label className="muted">{text('最低已實現淨損益', 'Minimum net realized PnL')} ({currency})<input className="text-input" data-testid="cycle-min-net" inputMode="decimal" placeholder={text('不限', 'Any')} value={cycleInputs.minimum} aria-invalid={cycleRequest.error === 'amount'} onChange={event => setCycleInputs({...cycleInputs,minimum:event.target.value})} /></label>
          <label className="muted">{text('排序', 'Sort')}<select className="text-input" data-testid="cycle-sort" value={cycleInputs.sort} onChange={event => setCycleInputs({...cycleInputs,sort:event.target.value})}>
            <option value="native">{text('原紀錄順序', "saved record order")}</option>
            <option value="entry_asc">{text('開倉時間：舊至新', 'Entry time: oldest first')}</option><option value="entry_desc">{text('開倉時間：新至舊', 'Entry time: newest first')}</option>
            <option value="net_realized_asc">{text('已實現淨損益：低至高', 'Net realized PnL: lowest first')}</option><option value="net_realized_desc">{text('已實現淨損益：高至低', 'Net realized PnL: highest first')}</option>
          </select></label>
        </div>
        <button className="inline-action-button" data-testid="cycle-clear" type="button" onClick={() => {setCycleInputs(emptyCycleInputs);setFilter({});setCursor(undefined);setSelected(null)}}>{text('清除篩選', 'Clear filters')}</button>
        {cycleRequest.error ? <p role="alert" className="page-error" data-testid="cycle-query-invalid">{cycleRequest.error === 'amount'
          ? text(`最低已實現淨損益格式或範圍無效；最多 ${scales.money_scale} 位小數。`, `Invalid minimum net realized PnL format or range; at most ${scales.money_scale} decimal places.`)
          : text('請輸入有效的 UTC 日期（YYYY-MM-DD）；起日不得晚於迄日。', 'Enter valid UTC dates (YYYY-MM-DD); the from date must not follow the through date.')}</p> : null}
      </> : null}
      {query.isFetching ? <p className="inline-loading">{text('載入中…', 'Loading…')}</p> : null}
      {query.error ? <p className="page-error" role="alert" data-testid="perpetual-query-error">{query.error instanceof AppApiError && query.error.code === 'perpetual_query_budget'
        ? text('排序資料量超過上限，請縮小日期、方向、狀態或損益條件後重試。', 'Too many records to sort. Narrow the dates, direction, status or PnL filters and retry.')
        : text('無法核對或讀取這份紀錄，請檢查查詢條件或重新載入。', 'This record could not be verified or loaded; check the query or reload to retry.')}</p> : null}
      {query.data?.available === false ? <p data-testid="perpetual-detail-unavailable">{text('這份舊結果未保存此類明細。',"This older result did not preserve this detail group.")}</p> : null}
      {pageData && !query.isFetching ? <>
        {Object.keys(filter).length ? <button className="inline-action-button" onClick={() => { setFilter({}); setCursor(undefined) }}>{text('查看全部紀錄','Show all records')}</button> : null}
        {section === 'perpetual_fills' && pageData.rows.length ? <div data-testid="perpetual-fill-markers">
          <p>{text('本頁成交：點擊查看成交紀錄。','Current-page fills: click to inspect a fill.')}</p>
          <Plot data={[{ type:'scatter', mode:'markers', x:pageData.rows.map(row => rowValue('event_time_ns',row.event_time_ns,scales)),
            y:pageData.rows.map(row => Number(exactPerpetualAmount(row.price_atoms,scales.price_scale))),
            customdata:pageData.rows, text:pageData.rows.map(row => shortTrackingId(String(row.fill_id))), marker:{size:9}, hovertemplate:'%{x}<br>%{y:.2f}<br>%{text}<extra></extra>' }]}
            layout={makeChartLayout({xTitle:text('成交時間（UTC）','Fill time (UTC)'),yTitle:text('成交價格','Fill price')})} config={plotConfig} className="plot-card" useResizeHandler style={{width:'100%',height:'280px'}}
            onClick={(event:any) => { const row=event.points?.[0]?.customdata; if(row) setSelected(row) }} />
        </div> : null}
        <div className="data-table-wrap paged-table-wrap account-record-table"><table className="data-table"><thead><tr>{columns.map(([key, label]) => <th key={key} className={key.endsWith('_atoms') ? 'table-number' : undefined}>{label}</th>)}</tr></thead>
          <tbody>{pageData.rows.map(row => <tr key={String(row.fill_id ?? row.cycle_id ?? row.order_id ?? row.journal_cursor ?? row.observation_time_ns) + ':' + String(row.sequence_decimal ?? row.event_time_ns ?? '')} tabIndex={0} data-testid="perpetual-row" onClick={() => setSelected(row)} onKeyDown={event => { if (event.key === 'Enter') setSelected(row) }}>
            {columns.map(([key]) => <td key={key} className={key.endsWith('_atoms') ? 'table-number' : undefined} title={String(row[key] ?? '—')}>{key === 'completed'
              ? row[key] === true ? text('已平倉', 'Closed') : row[key] === false ? text('未平倉', 'Open') : '—'
              : (key === 'fill_id' || (key === 'order_id' && row[key] != null)) ? <TrackingId value={String(row[key])} language={language} /> : ledgerDisplayValue(key, row[key], scales, language)}</td>)}
          </tr>)}</tbody></table></div>
        {!pageData.rows.length ? <p>{text('沒有此類紀錄。', "No records in this group.")}</p> : null}
        <p className="muted" data-testid="perpetual-page-counts">{text('本頁','Page')} {Math.floor(pageData.pagination.offset/pageSize)+1} · {pageData.rows.length ? pageData.pagination.offset + 1 : 0}–{pageData.pagination.offset + pageData.rows.length} / {pageData.pagination.row_count} · {text('全類別總筆數',"Total records in group")}: {pageData.pagination.global_row_count ?? pageData.pagination.row_count}</p>
        <div className="inline-actions account-record-pager">
        <select className="text-input text-input-compact" aria-label={text('每頁筆數', 'Page size')} value={pageSize} onChange={event => { setPageSize(Number(event.target.value)); setCursor(undefined); setSelected(null) }}>
          {[25, 50, 100, 200].map(size => <option key={size} value={size}>{size}</option>)}
        </select>
        <button className="inline-action-button" type="button" onClick={() => { setCursor(undefined); setSelected(null) }}>{text('回到首頁', 'First page')}</button>
        <button className="inline-action-button" type="button" data-testid="perpetual-previous" disabled={!cursorHistory.length} onClick={() => { setPagination({ identity: queryIdentity, cursor: cursorHistory[cursorHistory.length - 1], history: cursorHistory.slice(0, -1) }); setSelected(null) }}>{text('上一頁', 'Previous page')}</button>
        <button className="inline-action-button" type="button" data-testid="perpetual-next" disabled={!pageData.pagination.has_next || !pageData.pagination.next_cursor} onClick={() => { setPagination({ identity: queryIdentity, cursor: pageData.pagination.next_cursor ?? undefined, history: [...cursorHistory, cursor] }); setSelected(null) }}>{text('下一頁', 'Next page')}</button>
        </div>
      </> : null}
      {selected ? <div><TradeMarkerInfoPanel marker={null} language={language} nativeLines={Object.entries(selected).map(([key,value]) => `${key}: ${rowValue(key,value,scales)}`)} />
        {section==='perpetual_trade_cycles' && selected.cycle_id!==undefined ? <SelectedCycleFills key={String(selected.cycle_id)} cycle={selected} runId={runId} candidateId={candidateId} scales={scales} currency={currency} language={language}
          onFill={fillId=>{setSection('perpetual_fills');setFilter({fillId});setCursor(undefined);setSelected(null)}} /> : null}
        {selected.cycle_id ? <button className="inline-action-button" onClick={() => { setSection('perpetual_fills'); setFilter({cycleId:String(selected.cycle_id)}); setCursor(undefined); setSelected(null) }}>{text('查看這筆交易的所有成交','Show all fills for this trade')}</button> : null}
        {selected.order_id ? <><button className="inline-action-button" onClick={() => {setSection('perpetual_orders');setFilter({orderId:String(selected.order_id)});setCursor(undefined);setSelected(null)}}>{text('查看相關訂單時間線','Related order timeline')}</button>
          <button className="inline-action-button" onClick={() => {setSection('perpetual_fills');setFilter({orderId:String(selected.order_id)});setCursor(undefined);setSelected(null)}}>{text('查看此訂單成交','Related order fills')}</button></> : null}
        {selected.fill_id && selected.event_time_ns ? <button className="inline-action-button" onClick={() => {setSection('perpetual_valuation_series');setFilter({timeNs:String(selected.event_time_ns)});setCursor(undefined);setSelected(null)}}>{text('查看此時估值','Valuation at this time')}</button> : null}
        {selected.fill_id ? <div className="result-source-group"><p className="muted">{text('模擬追蹤編號，非交易所成交號','Simulation tracking ID, not an exchange fill ID')}</p><TrackingId value={String(selected.fill_id)} language={language} /></div> : null}
      </div> : null}
    </SectionCard></details>,
  })}</>
}
import { memberEmbed } from '../memberEmbed'
