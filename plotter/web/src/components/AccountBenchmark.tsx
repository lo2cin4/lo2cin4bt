import { type ReactNode } from 'react'
import { useQuery } from '@tanstack/react-query'
import { api, type PerpetualBenchmarkReport } from '../api'
import { validBenchmark, type BenchmarkIdentity } from './perpetualBenchmark'
import {ResultSource} from './ResultSources'
import {InfoHint} from './InfoHint'
import {useSelectedCandidateDetail} from './SelectedNativeAnalysis'

export function SummaryCards({items,wide=false}: {items:Array<[ReactNode,string,string?]>;wide?:boolean}) {
  return <div className="metric-grid metric-grid-tight result-summary-grid" style={wide?{gridTemplateColumns:'repeat(auto-fit,minmax(min(100%,320px),1fr))'}:undefined}>{items.map(([label,value,original],index)=>
    <div className="metric-card compact" key={index}><div className="metric-label">{label}</div>
      <strong className="metric-value metric-value-small" title={original ?? value}>{value}</strong></div>)}</div>
}

export const nativeNumber = (value: unknown, language: string, kind: 'ratio' | 'percent' | 'pp' = 'ratio') =>
  typeof value !== 'number' || !Number.isFinite(value) ? '—' : new Intl.NumberFormat(language,{
    minimumFractionDigits:2,maximumFractionDigits:2,...(kind==='percent'?{style:'percent' as const}:{})
  }).format(kind==='pp'?value*100:value)

export function useNativeBenchmark(detail:BenchmarkIdentity|undefined,runId:string,candidateId:string) {
  const query=useQuery({queryKey:['account-benchmark-report',runId,candidateId],
    queryFn:({signal})=>api.accountBenchmarkReport(runId,candidateId,signal),
    enabled:Boolean(detail && ['usdt_perpetual','cash_ledger_only'].includes(detail.result_type) && detail.result_materialization!=='summary_only'),retry:false,staleTime:60000})
  const valid=Boolean(detail && validBenchmark(query.data,detail,runId,candidateId))
  return {report:query.data,valid,loading:query.isFetching,error:Boolean(query.error || query.data && !valid)}
}

export function SelectedAccountBenchmark({runId,candidateId,language}:{runId:string;candidateId:string;language:'en'|'zh-Hant'}) {
  const detail=useSelectedCandidateDetail(runId,candidateId,Boolean(candidateId))
  return detail.data && ['cash_ledger_only','usdt_perpetual'].includes(detail.data.result_type)
    ? <AccountBenchmarkSummary detail={detail.data} runId={runId} candidateId={candidateId} language={language} /> : null
}

export function AccountBenchmarkSummary({detail,runId,candidateId,language}:{detail:BenchmarkIdentity;runId:string;candidateId:string;language:'en'|'zh-Hant'}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const query=useNativeBenchmark(detail,runId,candidateId),report=query.report
  if(query.loading)return <p>{text('載入帳戶比較…','Loading comparison…')}</p>
  if(query.error)return <p data-testid="native-benchmark-error" role="alert" className="page-error">{text("帳戶比較核對失敗。","Account comparison verification failed.")}</p>
  const missingReason=report && !report.available ? report.reason : 'not_generated'
  if(!query.valid || !report?.available)return <p data-testid="native-benchmark-status" title={missingReason}>{text('未保存基準帳戶。','No saved benchmark account.')}</p>
  const m=report.benchmark_metrics,e=report.excess
  const items:Array<[string,number|null,'ratio'|'percent'|'pp',string|null]>=[
    [text('基準總報酬','Benchmark return'),m.total_return.value,'percent',m.total_return.reason],
    [text('基準年化報酬','Benchmark annual return'),m.cagr.value,'percent',m.cagr.reason],
    [text('基準夏普比率','Benchmark Sharpe'),m.sharpe.value,'ratio',m.sharpe.reason],
    [text('基準卡瑪比率','Benchmark Calmar'),m.calmar.value,'ratio',m.calmar.reason],
    [text('總報酬差（百分點）','Total return gap (pp)'),e.total_return,'pp',e.reason],
    [text('年化報酬差（百分點）','Annual return gap (pp)'),e.cagr,'pp',e.reason],
  ]
  return <div className="kpi-panel" style={{gridColumn:'1 / -1',alignSelf:'stretch'}} data-testid="native-benchmark-summary">
    <div className="kpi-panel-title">{text('基準帳戶比較','Benchmark account')} <InfoHint label={text('基準帳戶比較','Benchmark account')} body={text('首個合法時點投入後持有，沿原資金及成本。差額為策略減基準（百分點）；年化為複利年增長；夏普按總波動衡量回報；卡瑪為年化報酬除以最大回撤。','Invests at the first eligible time, then holds with the same cash and costs. Gaps are strategy minus benchmark (pp); annual return is compounded growth; Sharpe adjusts for volatility; Calmar is annual return / maximum drawdown.')} /></div>
    <SummaryCards wide items={items.map(([label,value,kind,reason])=>[label,nativeNumber(value,language,kind),reason??String(value)])} />
    <ResultSource label={text('比較來源','Comparison source')} data={report} />
  </div>
}

export function pairedAccountTraces(report:Extract<PerpetualBenchmarkReport,{available:true}>,scale:number,language:string,visible:boolean) {
  return (visible?['primary','benchmark']:['primary']).map(side=>({type:'scatter',mode:'lines',
    name:side==='primary'?(language==='zh-Hant'?'策略帳戶':'Strategy account'):(language==='zh-Hant'?'基準帳戶':'Benchmark account'),
    x:report.display_points.map(p=>new Date(Number(BigInt(p.observation_time_ns)/1000000n)).toISOString()),
    y:report.display_points.map(p=>Number(exactPerpetualAmount(side==='primary'?p.primary_equity_atoms:p.benchmark_equity_atoms,scale))),
    hovertemplate:'%{x|%Y-%m-%d %H:%M UTC}<br>%{y:.2f}<extra>%{fullData.name}</extra>'}))
}

export function exactPerpetualAmount(value: unknown, scale: number): string {
  if (typeof value !== 'string' || !/^-?\d+$/.test(value) || !Number.isInteger(scale) || scale < 0 || scale > 18) return '—'
  const negative = value.startsWith('-')
  const digits = value.replace(/^-/, '').padStart(scale + 1, '0')
  return (negative ? '-' : '') + (scale ? digits.slice(0, -scale) + '.' + digits.slice(-scale) : digits)
}

