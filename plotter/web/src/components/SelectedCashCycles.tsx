import {useQuery} from '@tanstack/react-query'
import {api} from '../api'
import {validCashPerformanceContext,validCashAnalysisReports,validCashLedgerAnalysisContext} from './cashAnalysisContext'
import {InfoHint} from './InfoHint'
import {ResultSource} from './ResultSources'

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
  const query=useQuery({queryKey:['cash-analysis',runId,candidateId,detail?.native_result_hash,detail?.request_hash,detail?.source_content_hash],
    queryFn:({signal})=>api.cashAnalysis(runId,candidateId,signal),enabled:verified,retry:false,staleTime:60000})
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const source:any=query.data
  const values=cashCycleValues(detail,overview,query.data,runId,candidateId)
  const loading=detailQuery.isFetching || query.isFetching
  return <div className="kpi-panel" data-testid="selected-cash-cycles">
    <div className="kpi-panel-title">{text('已平倉週期品質','Completed-cycle quality')} <InfoHint label={text('週期口徑','Cycle definition')} body={text('只計原生已平倉週期，排除未平倉；不同於成交筆數或舊 Trades。勝率與 PF 沿用正式淨損益統計。','Native completed cycles only, excluding open cycles; distinct from fills and legacy Trades. Win rate and PF use formal net-PnL statistics.')} /></div>
    {loading ? <p role="status">{text('載入所選候選週期…','Loading selected cycles…')}</p>
      : detailQuery.error || query.error || !values ? <p role="status">{text('未提供：週期來源未核實或讀取失敗。','Unavailable: cycle source unverified or read failed.')}</p>
      : <><div className="kpi-compact-list">{[
        [text('已平倉週期','Completed cycles'),String(values.count),values.count],
        ...(values.count > 0 ? [
          [text('已平倉週期勝率','Completed-cycle win rate'),values.win===null?text('未提供','Unavailable'):(values.win*100).toFixed(2)+'%',values.win],
          [text('獲利因子','Profit factor'),values.pf===null?text('未提供','Unavailable'):values.pf.toFixed(2),values.pf],
        ] : []),
      ].map(([label,value,exact])=><div className="kpi-compact-row" key={String(label)}><span>{label}{label===text('獲利因子','Profit factor') && <InfoHint label={text('獲利因子','Profit factor')} body={text('已平倉週期的盈利合計除以虧損合計的絕對值；缺少有效分母時不提供。','Total profits divided by absolute total losses across completed cycles; unavailable without a valid denominator.')} />}</span><strong title={exact===null?undefined:String(exact)}>{value}</strong></div>)}</div>
      {values.count===0 && <p>{text('尚無已平倉週期樣本，勝率及交易報酬圖表暫無資料。','No completed-cycle samples yet; win rate and trade-return charts have no data.')}</p>}
      <ResultSource label={text('所選週期精確來源','Selected cycle exact source')} data={{runId,candidateId,statistics:source?.trade.statistics,cycle_metrics:source?.trade.cycle_metrics,source_hashes:source?.source_hashes.trade}} /></>}
  </div>
}
