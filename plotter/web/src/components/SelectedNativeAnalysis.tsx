import {metricTone} from './metricPresentation'
import { InfoHint } from './InfoHint'
import { useQuery } from '@tanstack/react-query'
import { api,type PerpetualDetail } from '../api'
import {percentageAnalysis,percentageReason} from './perpetualPercentage'
import {summaryExposure,summaryMeanReturn,summaryDisplay} from './selectedSummaryFields'

export function useSelectedCandidateDetail(runId:string,candidateId:string,enabled:boolean) {
  return useQuery({queryKey:['backtest-detail',runId,candidateId],
    queryFn:({signal})=>api.backtestDetail(runId,candidateId,signal),enabled,staleTime:60000,gcTime:0})
}

/** Five display values from the same formal report queries used by the detail cards. */
export function SelectedNativeAnalysis({detail,runId,candidateId,language,valueOnly=false}: {
  detail:PerpetualDetail & {run_id?:string;backtest_id?:string};runId:string;candidateId:string;language:'en'|'zh-Hant';valueOnly?:boolean
}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const account=detail.execution_spec?.account
  const identity=detail.run_id===runId && detail.backtest_id===candidateId && Boolean(account?.identity?.base_currency && account?.scales)
  const summaryOnly=detail.result_materialization==='summary_only'
  const enabled=identity && !summaryOnly && !valueOnly
  const equity=useQuery({queryKey:['perpetual-equity-report',runId,candidateId],queryFn:({signal})=>api.perpetualEquityReport(runId,candidateId,signal),enabled,retry:false,staleTime:60000,gcTime:0})
  const trade=useQuery({queryKey:['perpetual-trade-report',runId,candidateId],queryFn:({signal})=>api.perpetualTradeReport(runId,candidateId,signal),enabled,retry:false,staleTime:60000,gcTime:0})
  const reasonText=(reason?:string|null)=>({
    no_positive_running_peak:text('沒有正數歷史高點。','No positive peak.'),
    non_positive_opening_equity:text('期初淨值不是正數。','Non-positive opening equity.'),
    no_negative_drawdown:text('沒有回撤，恢復因子不適用。','No drawdown; recovery factor is undefined.'),
    no_positive_pnl:text('沒有已平倉盈利交易。','No completed winning trades.'),
    no_completed_cycles:text('沒有已平倉交易。','No completed trades.'),
    no_losing_pnl:text('沒有虧損金額可作分母。','No losing amount supplies a denominator.'),
  } as Record<string,string>)[reason??''] ?? text('正式來源沒有提供此值，不能以零代替。','The formal source does not provide this value; zero is not substituted.')
  const reportIssue=(kind:'equity'|'trade')=>{
    if(!identity)return text("所選結果與資料不符，暫不顯示。","Data does not match the selected result; values are not shown.")
    if(summaryOnly)return text('未提供：僅保存摘要，需完整回測資料。','Not provided: summary only; full candidate data is required.')
    const query=kind==='equity'?equity:trade,report=query.data
    if(query.isFetching)return text('載入所選結果…','Loading selected candidate…')
    if(query.error)return text('未提供：報告讀取或來源驗證失敗。','Not provided: report read or source verification failed.')
    if(!report || report.run_id!==runId || report.candidate_id!==candidateId || report.schema_version!==`perpetual_${kind}_report.v1`
      || report.scope!=='candidate' || report.currency!==account.identity.base_currency || report.money_scale!==account.scales.money_scale
      || report.available && (typeof report.source_hash!=='string' || !/^(?:sha256:)?[a-fA-F0-9]{64}$/.test(report.source_hash)))
      return text("報告與所選結果不符，暫不顯示。","The report does not match the selected result; values are not shown.")
    if(!report.available)return text('未提供：','Not provided: ')+reasonText(report.reason)
    return undefined
  }
  const validNumber=(field:string,n:unknown):n is number=>typeof n==='number' && Number.isFinite(n)
    && (field!=='completed_count'||Number.isSafeInteger(n)&&n>=0) && (field!=='average_drawdown'||n<=0)
    && (field!=='profit_factor'||n>=0) && (field!=='positive_gini'||n>=0&&n<=1)
  const value=(kind:'equity'|'trade',field:string,reason?:string|null,percent=false)=>{
    const issue=reportIssue(kind)
    if(issue)return issue
    const report=(kind==='equity'?equity:trade).data!
    const statistics=report.statistics as Record<string,unknown>|null
    const n=field==='positive_gini'?trade.data?.positive_gini:statistics?.[field]
    if(!validNumber(field,n))
      return text('未提供：','Not provided: ')+reasonText(reason)
    return new Intl.NumberFormat(language,{minimumFractionDigits:field==='completed_count'?0:2,maximumFractionDigits:field==='completed_count'?0:2,...(percent?{style:'percent' as const}:{})}).format(n)
  }
  if(valueOnly){
    const raw=equity.data?.statistics?.average_drawdown
    const issue=reportIssue('equity')
    const available=!issue && validNumber('average_drawdown',raw)
    return <span className={metricTone('average_drawdown',available?raw:null)} title={available?String(raw):issue || equity.data?.statistics?.average_drawdown_reason || reasonText()}>{available?value('equity','average_drawdown',undefined,true):'—'}</span>
  }
  const percentage=percentageAnalysis(trade.data)
  const mean=summaryMeanReturn(trade.data,percentage.available),exposure=summaryExposure(equity.data)
  const percentValue=(kind:'equity'|'trade',metric:{value:number|null;reason:string|null})=>reportIssue(kind) ?? summaryDisplay(metric,true,language,percentageReason)
  const fields=[
    ['average_drawdown',text('平均回撤','Average drawdown'),value('equity','average_drawdown',equity.data?.statistics?.average_drawdown_reason,true)],
    ['recovery_factor',text('恢復因子','Recovery factor'),value('equity','recovery_factor',equity.data?.statistics?.recovery_factor_reason)],
    ['completed_count',text('已平倉交易','Completed trades'),value('trade','completed_count')],
    ['profit_factor',text('獲利因子','Profit factor'),value('trade','profit_factor',trade.data?.statistics?.profit_factor_reason)],
    ['positive_gini',text('盈利吉尼係數（Gini）','Profit Gini'),value('trade','positive_gini',trade.data?.positive_lorenz_reason)],
    ['mean_return',text('平均交易報酬','Average trade return'),percentValue('trade',mean)],
    ['exposure',text('持倉時間比例','Time in market'),percentValue('equity',exposure)],
  ]
  const noCompletedCycles = !reportIssue('trade') && trade.data?.statistics?.completed_count === 0
  const visibleFields = noCompletedCycles ? fields.filter(([key]) => ['completed_count','mean_return','exposure'].includes(key)
    || !reportIssue('equity') && ['average_drawdown','recovery_factor'].includes(key)
      && typeof (equity.data?.statistics as Record<string,unknown>|null)?.[key] === 'number'
      && Number.isFinite((equity.data?.statistics as Record<string,unknown>)[key])) : fields
  const help:Record<string,string>={
    mean_return:text('已平倉交易的淨報酬平均，不是平均損益金額。','Mean net return of completed trades, not mean PnL amount.'),
    exposure:text('有持倉時間佔評分期間的比例。','Time with a position as a share of the scored period.'),
    average_drawdown:text('各回撤區間最深跌幅的平均，包含未恢復區間。','Mean episode drawdown, including unrecovered episodes.'),
    recovery_factor:text('區間報酬除以最大回撤；無有效分母則不提供。','Period return divided by maximum drawdown; requires a valid denominator.'),
    completed_count:text("已完成開倉至平倉的交易數，不含未平倉部位。",'Count of completed entry-to-exit cycles, excluding open positions.'),
    profit_factor:text('盈利合計除以虧損合計的絕對值，以倍數表示。','Total profits divided by absolute total losses, shown as a multiple.'),
    positive_gini:text('盈利集中程度，0至1，越高越集中。','Profit concentration, 0 to 1; higher means more concentrated.'),
  }
  const acfIssue=reportIssue('trade')
  const acfText=acfIssue ?? (!percentage.available ? text('未提供：','Not provided: ')+percentageReason(percentage.reason,language)
    : !percentage.acf.available ? text('未提供：','Not provided: ')+percentageReason(percentage.acf.reason,language)
    : `${new Intl.NumberFormat(language,{minimumFractionDigits:2,maximumFractionDigits:2}).format(percentage.acf.points[0].correlation)} · ${text('全部已平倉交易','All completed trades')}: ${percentage.completed_count}`)
  return <div className="kpi-panel" data-testid="selected-native-analysis" data-run-id={runId} data-candidate-id={candidateId}>
    <div className="kpi-panel-title">{text('交易分析','Trade analysis')}</div>
    <div className="kpi-compact-list">{visibleFields.filter(([key])=>key!=='average_drawdown').map(([key,label,display])=>{
      const kind=key==='average_drawdown'||key==='recovery_factor'||key==='exposure'?'equity':'trade'
      const raw=key==='mean_return'?mean.value:key==='exposure'?exposure.value:key==='positive_gini'?trade.data?.positive_gini:((kind==='equity'?equity:trade).data?.statistics as Record<string,unknown>|undefined)?.[key]
      const available=!reportIssue(kind)&&validNumber(key,raw)
      return <div className="kpi-compact-row" key={key}><span className="kpi-compact-label">{label} {help[key] && <InfoHint label={label} body={help[key]} />}</span><span className={`kpi-compact-value ${metricTone(key==='mean_return'?'avg_trade_return':key,available?raw:null)}`} title={available?String(raw):display} data-testid={'selected-native-'+key}>{available?display:'—'}</span></div>
    })}</div>
    {noCompletedCycles && <p>{text('未有已平倉交易，勝率及交易報酬暫不適用。','There are no completed trades; win rate and trade returns do not apply yet.')}</p>}
    {noCompletedCycles && reportIssue('equity') && <p role="status">{reportIssue('equity')}</p>}
    <details data-testid="selected-native-method"><summary>{text('計算方式與交易報酬關聯','Calculation method and trade-return association')} <InfoHint label={text('相鄰交易報酬關聯','Adjacent trade-return association')} body={text('比較相隔一筆交易的淨報酬關聯；不代表策略有效或統計顯著。','Association between adjacent trade net returns; it does not establish strategy validity or statistical significance.')} /></summary><p className="muted">{text("分析來自完整估值與交易；主績效維持交易日結計算方式，已平倉交易不等同舊版交易次數。",'Analysis uses full valuations and trade cycles; headline performance retains the session-close basis, and completed cycles differ from legacy trade counts.')}</p>
    <p className="muted" data-testid="native-acf-summary">{text('相鄰交易報酬關聯','Adjacent trade-return association')}: {acfText}</p></details>
  </div>
}
