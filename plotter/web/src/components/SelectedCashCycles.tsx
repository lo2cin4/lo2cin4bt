import {metricTone} from './metricPresentation'
import {useQuery} from '@tanstack/react-query'
import {api} from '../api'
import {validCashPerformanceContext,validCashAnalysisReports,validCashLedgerAnalysisContext} from './cashAnalysisContext'
import {InfoHint} from './InfoHint'
import {ResultSource} from './ResultSources'
import {percentageAnalysis,percentageReason} from './perpetualPercentage'
import {summaryMetric,summaryExposure,summaryMeanReturn,summaryDisplay} from './selectedSummaryFields'

export function cashCycleValues(detail:any,overview:any,data:any,runId:string,candidateId:string) {
  if(!validCashPerformanceContext(detail,overview,runId,candidateId) || !validCashAnalysisReports(detail,overview,data,runId,candidateId) || !data.trade.available)return null
  const trade=data.trade,stats=trade.statistics,metrics=trade.cycle_metrics,win=metrics?.completed_cycle_win_fraction,count=stats?.completed_count
  if(!Number.isSafeInteger(count) || count<0 || metrics?.sample_count!==count || metrics.population!=='all_completed_native_cycles_excluding_open_cycles'
    || win?.denominator!==count || win.unit!=='fraction' || !Number.isSafeInteger(win.winning_count) || win.winning_count<0 || win.winning_count>count
    || !(win.value===null ? typeof win.reason==='string' : typeof win.value==='number' && Number.isFinite(win.value) && win.value>=0 && win.value<=1 && win.reason===null)
    || !(stats.profit_factor===null ? typeof stats.profit_factor_reason==='string' : typeof stats.profit_factor==='number' && Number.isFinite(stats.profit_factor) && stats.profit_factor>=0)
    || count===0 && (win.value!==null || stats.profit_factor!==null))return null
  return {count,win:win.value as number|null,pf:stats.profit_factor as number|null}
}

export function SelectedCashCycles({detailQuery,overview,runId,candidateId,language}:{detailQuery:any;overview:any;runId:string;candidateId:string;language:'en'|'zh-Hant'}) {
  const detail=detailQuery.data,verified=validCashPerformanceContext(detail,overview,runId,candidateId) && validCashLedgerAnalysisContext(detail,runId,candidateId)
  const query=useQuery({queryKey:['cash-analysis-summary',runId,candidateId,detail?.native_result_hash,detail?.request_hash,detail?.source_content_hash],
    queryFn:({signal})=>api.cashAnalysisSummary(runId,candidateId,signal),enabled:verified,retry:false,staleTime:60000})
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const source:any=query.data
  const values=cashCycleValues(detail,overview,query.data,runId,candidateId)
  const reportsValid=validCashAnalysisReports(detail,overview,source,runId,candidateId)
  const percentage=reportsValid?percentageAnalysis(source.trade,source.source_hashes.trade):null
  const extra=reportsValid?[
    ['recovery_factor',text('恢復因子','Recovery factor'),summaryMetric(source.equity,'recovery_factor'),false],
    ['avg_trade_return',text('平均交易報酬','Average trade return'),summaryMeanReturn(source.trade,percentage?.available===true),true],
    ['exposure',text('持倉時間比例','Time in market'),summaryExposure(source.equity),true],
  ] as const:[]
  const help=[
    text('區間報酬相對最大回撤；沒有回撤時不提供。','Period return relative to maximum drawdown; unavailable without drawdown.'),
    text('已平倉交易的淨報酬平均，不是平均損益金額。','Mean net return of completed trades, not mean PnL amount.'),
    text('有持倉時間佔評分期間的比例。','Time with a position as a share of the scored period.'),
  ]
  const loading=detailQuery.isFetching || query.isFetching
  return <div className="kpi-panel" data-testid="selected-cash-cycles">
    <div className="kpi-panel-title">{text('已平倉交易表現','Completed-trade performance')} <InfoHint label={text('交易計算方式','Trade definition')} body={text("只計已平倉交易，不含未平倉交易；一筆交易可有多次成交。勝率與獲利因子使用保存的淨損益。","Completed trades only, excluding open trades; one trade can include several fills. Win rate and profit factor use saved net PnL.")} /></div>
    {loading ? <p role="status">{text('載入所選交易…','Loading selected trades…')}</p>
      : detailQuery.error || query.error || !values ? <p role="status">{text('交易資料未能讀取或通過核對，暫不顯示。','Trade data could not be read or verified; values are not shown.')}</p>
      : <><div className="kpi-compact-list">{[
        [text('已平倉交易','Completed trades'),String(values.count),values.count],
        ...(values.count > 0 ? [
          [text('已平倉交易勝率','Completed-trade win rate'),values.win===null?'—':(values.win*100).toFixed(2)+'%',values.win],
          [text('獲利因子','Profit factor'),values.pf===null?'—':values.pf.toFixed(2),values.pf],
        ] : []),
      ].map(([label,value,exact])=><div className="kpi-compact-row" key={String(label)}><span>{label}{label===text('獲利因子','Profit factor') && <InfoHint label={text('獲利因子','Profit factor')} body={text('已平倉交易的盈利合計除以虧損合計的絕對值；缺少有效分母時不提供。','Total profits divided by absolute total losses across completed trades; unavailable without a valid denominator.')} />}</span><strong title={exact===null?undefined:String(exact)}>{value}</strong></div>)}
      {extra.map(([key,label,metric,percent],i)=><div className="kpi-compact-row" key={label}><span>{label} <InfoHint label={label} body={help[i]} /></span><strong className={`kpi-compact-value ${metricTone(key,metric.value)}`} title={metric.value===null?metric.reason||undefined:String(metric.value)}>{metric.value===null?'—':summaryDisplay(metric,percent,language,percentageReason)}</strong></div>)}</div>
      {values.count===0 && <p>{text('未有已平倉交易，勝率及交易報酬暫不適用。','There are no completed trades; win rate and trade returns do not apply yet.')}</p>}
      <ResultSource label={text('所選交易來源','Selected trade source')} data={{runId,candidateId,statistics:source?.trade.statistics,cycle_metrics:source?.trade.cycle_metrics,source_hashes:source?.source_hashes.trade}} /></>}
  </div>
}
