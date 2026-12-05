import {metricTone,signedDifference} from './metricPresentation'
import { type ReactNode } from 'react'
import { useQuery } from '@tanstack/react-query'
import { api, type PerpetualBenchmarkReport } from '../api'
import { validBenchmark, type BenchmarkIdentity } from './perpetualBenchmark'

import {InfoHint} from './InfoHint'
import {useSelectedCandidateDetail} from './SelectedNativeAnalysis'

export function SummaryCards({items,wide=false}: {items:Array<[ReactNode,string,string?,string?]>;wide?:boolean}) {
  return <div className="metric-grid metric-grid-tight result-summary-grid" style={wide?{gridTemplateColumns:'repeat(auto-fit,minmax(min(100%,320px),1fr))'}:undefined}>{items.map(([label,value,original,tone],index)=>
    <div className="metric-card compact" key={index}><div className="metric-label">{label}</div>
      <strong className={`metric-value metric-value-small ${tone||'tone-neutral'}`} title={original ?? value}>{value}</strong></div>)}</div>
}

export const nativeNumber = (value: unknown, language: string, kind: 'ratio' | 'percent' | 'pp' = 'ratio') =>
  typeof value !== 'number' || !Number.isFinite(value) ? '—' : new Intl.NumberFormat(language,{
    minimumFractionDigits:2,maximumFractionDigits:2,...(kind==='percent'?{style:'percent' as const}:{})
  }).format(kind==='pp'?value*100:value)

export function BenchmarkGap({label,value,reason,language}:{label:string;value:unknown;reason?:string|null;language:'en'|'zh-Hant'}) {
  const valid=typeof value==='number' && Number.isFinite(value),tone=metricTone('excess_return',value)
  const direction=valid ? value>0 ? ['領先','Ahead'] : value<0 ? ['落後','Behind'] : ['持平','Level'] : null
  const display=signedDifference(value,language)
  return <div className={`benchmark-gap-item ${tone}`} title={reason??String(value)}>
    <div className="benchmark-gap-label">{label} <InfoHint label={label} body={language==='zh-Hant'?'兩個報酬百分比直接相減；例如10%減7%顯示+3%，代表相差3個百分點，並非相對增長率。':'Subtract the two return percentages directly: 10% minus 7% displays +3%, a difference of 3 percentage points, not relative percentage change.'} />{direction && <span className={`semantic-badge ${tone}`}>{direction[language==='zh-Hant'?0:1]}</span>}</div>
    <strong className={`benchmark-gap-value ${tone}`}>{display}</strong>
  </div>
}

export function useNativeBenchmark(detail:BenchmarkIdentity|undefined,runId:string,candidateId:string) {
  const query=useQuery({queryKey:['account-benchmark-report',runId,candidateId],
    queryFn: async ({signal})=>{
      const route='/api/app/backtests/'+encodeURIComponent(runId)+'/'+encodeURIComponent(candidateId)+'/account-benchmark-report'
      if (memberEmbed && !await memberReportHasRoute(route)) return null
      return api.accountBenchmarkReport(runId,candidateId,signal)
    },
    enabled:Boolean(detail && ['usdt_perpetual','cash_ledger_only'].includes(detail.result_type) && detail.result_materialization!=='summary_only'),retry:false,staleTime:60000,gcTime:0})
  const report=query.data ?? undefined
  const valid=Boolean(detail && validBenchmark(report,detail,runId,candidateId))
  return {report,valid,loading:query.isFetching,error:Boolean(query.error || report && !valid),requestError:Boolean(query.error),validationError:Boolean(report && !valid)}
}

export function SelectedAccountBenchmark({runId,candidateId,language,strategy}:{runId:string;candidateId:string;strategy?:{backtest_id:string};language:'en'|'zh-Hant'}) {
  const detail=useSelectedCandidateDetail(runId,candidateId,Boolean(candidateId))
  return detail.data && ['cash_ledger_only','usdt_perpetual'].includes(detail.data.result_type)
    ? <AccountBenchmarkSummary detail={detail.data} strategy={strategy} runId={runId} candidateId={candidateId} language={language} /> : null
}

export function benchmarkBarGeometry(values: unknown[]) {
  const known=values.filter((v):v is number=>typeof v==='number' && Number.isFinite(v))
  const low=Math.min(0,...known),high=Math.max(0,...known),range=high-low,zero=range?(-low/range)*100:50
  return {zero,bars:values.map(value=>{
    if(typeof value!=='number' || !Number.isFinite(value)) return null
    const endpoint=range?(value-low)/range*100:zero
    return {left:Math.min(zero,endpoint),width:Math.abs(endpoint-zero)}
  })}
}

export function AccountBenchmarkSummary({detail,runId,candidateId,language,strategy}:{detail:BenchmarkIdentity;runId:string;candidateId:string;strategy?:{backtest_id:string;total_return?:number|null;cagr?:number|null;sharpe?:number|null;calmar?:number|null};language:'en'|'zh-Hant'}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const query=useNativeBenchmark(detail,runId,candidateId),report=query.report
  if(memberEmbed && (!query.valid || !report?.available)) return null
  if(detail.result_materialization==='summary_only')return <p data-testid="native-benchmark-status">{text('摘要暫未查詢基準。','Benchmark not queried for this summary.')}</p>
  if(query.loading)return <p className="inline-loading">{text('載入帳戶比較…','Loading comparison…')}</p>
  if(query.requestError)return <p data-testid="native-benchmark-error" role="alert" className="page-error">{text("帳戶比較載入失敗。","Account comparison failed to load.")}</p>
  if(query.validationError)return <p data-testid="native-benchmark-error" role="alert" className="page-error">{text("帳戶比較核對失敗。","Account comparison verification failed.")}</p>
  if(!report)return <p>{text('尚未查詢帳戶比較。','Account comparison not yet queried.')}</p>
  const missingReason=report && !report.available ? report.reason : 'not_generated'
  if(!query.valid || !report?.available)return <p data-testid="native-benchmark-status" title={missingReason}>{text('未保存基準帳戶。','No saved benchmark account.')}</p>
  return <BenchmarkComparisonView language={language} primary={strategy?.backtest_id===candidateId?strategy:undefined} metrics={report.benchmark_metrics} excess={report.excess} informationRatio={report.information_ratio} source="account" />
}
type ComparisonMetric = { value: number | null; reason?: string | null }
type ComparisonValues = Record<'total_return' | 'cagr' | 'sharpe' | 'calmar', ComparisonMetric>
export function BenchmarkComparisonView({language,primary,metrics,excess,informationRatio,source}:{language:'en'|'zh-Hant';primary?:{total_return?:number|null;cagr?:number|null;sharpe?:number|null;calmar?:number|null};metrics:ComparisonValues;excess:{total_return:number|null;cagr:number|null;reason?:string|null};informationRatio:ComparisonMetric;source:'account'|'reference'}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const labelHelpIR=()=> <>{text('資訊比率','Information ratio')} {source==='account' && <InfoHint label={text('資訊比率','Information ratio')} body={text('策略相對基準的報酬穩定程度；正數平均領先、負數平均落後。按每次資產快照計，未年化。','Stability of returns relative to the benchmark: positive means ahead on average, negative means behind. Per asset snapshot, not annualized.')+' '+(informationRatio.reason?text('這批資料暫不提供可核對的比率。','A verified ratio is unavailable for these records.'):'')} />}</>
  const m=metrics,e=excess
  const returns=[['total_return',text('總報酬','Total return'),e.total_return],['cagr',text('年化報酬','Annual return'),e.cagr]] as const
  const comparisons=[['sharpe',text('夏普比率','Sharpe')],['calmar',text('卡瑪比率','Calmar')]] as const
  return <div className="kpi-panel account-benchmark-comparison" data-testid="native-benchmark-summary">
    <div className="kpi-panel-title">{source==='account' ? text('基準帳戶比較','Benchmark account') : text('基準比較','Benchmark comparison')} <InfoHint label={source==='account' ? text('基準帳戶比較','Benchmark account') : text('基準比較','Benchmark comparison')} body={source==='account' ? text('首個合法時點投入後持有，沿原資金及成本。差額為策略減基準（百分點）；年化為複利年增長；夏普按總波動衡量回報；卡瑪為年化報酬除以最大回撤。','Invests at the first eligible time, then holds with the same cash and costs. Gaps are strategy minus benchmark (pp); annual return is compounded growth; Sharpe adjusts for volatility; Calmar is annual return / maximum drawdown.') : text('依保存結果提供的買入持有參考；差額沿用已保存數值。','Uses the saved buy-and-hold reference; gaps use saved values.')} /></div>
    <div className="benchmark-return-grid">{returns.map(([key,label,gap])=>{
      const values=[primary?.[key],m[key].value],{zero,bars}=benchmarkBarGeometry(values)
      return <div className="benchmark-return" key={key}><div className="benchmark-return-heading"><strong>{label}</strong><BenchmarkGap label={key==='total_return'?text('總報酬差','Total return gap'):text('年化報酬差','Annual return gap')} value={gap} reason={e.reason} language={language}/></div>
        {values.map((value,index)=>{const bar=bars[index];return <div className="benchmark-pair" key={index}><span>{index===0?(source==='account'?text('策略帳戶','Strategy account'):text('策略','Strategy')):(source==='account'?text('基準帳戶','Benchmark account'):text('買入持有參考','Buy-and-hold reference'))}</span><strong className={metricTone(key,value)} title={index===1?(m[key].reason??String(value)):String(value)}>{nativeNumber(value,language,'percent')}</strong><div className="benchmark-track" aria-hidden="true"><i className="benchmark-zero" style={{left:zero+'%'}}/>{bar&&<i className={`benchmark-bar ${index?'reference':''}`} style={{left:bar.left+'%',width:bar.width+'%'}}/>}</div></div>})}
      </div>})}</div>
    <div className="benchmark-support">{comparisons.map(([key,label])=><div key={key}><span>{label}</span><strong>{text('策略','Strategy')} {nativeNumber(primary?.[key],language)}</strong><strong title={m[key].reason??String(m[key].value)}>{text('基準','Benchmark')} {nativeNumber(m[key].value,language)}</strong></div>)}<div><span>{labelHelpIR()}</span><strong title={informationRatio.reason??String(informationRatio.value)}>{nativeNumber(informationRatio.value,language)}</strong></div></div>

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
import { memberEmbed, memberReportHasRoute } from '../memberEmbed'
