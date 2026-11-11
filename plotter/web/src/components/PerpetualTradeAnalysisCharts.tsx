import { SharedTradeOutcome } from './SharedTradeOutcome'
import {AnalysisFlow} from './AnalysisDiagram'
import { InfoHint } from './InfoHint'
import type { AccountTradeReport } from '../api'
import { Plot } from './LazyPlot'
import { makeChartLayout, plotConfig } from '../chartTheme'

export function SharedProfitCurve({points,language,onRendered,onError}:{points:Array<{cycle_fraction:number;profit_fraction:number}>;language:'en'|'zh-Hant';onRendered:()=>void;onError:()=>void}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  return <Plot onInitialized={()=>onRendered()} onUpdate={()=>onRendered()} onError={onError}
        data={[{type:'scatter',mode:'lines',name:text('盈利集中曲線','Positive-profit Lorenz'),
          x:points.map(p=>p.cycle_fraction),y:points.map(p=>p.profit_fraction),
          hovertemplate:'%{x:.2%}<br>%{y:.2%}<extra></extra>'},
          {type:'scatter',mode:'lines',name:text('平均分佈參考','Equality reference'),x:[0,1],y:[0,1],line:{dash:'dash'}}]}
        layout={makeChartLayout({autosize:true,xTitle:text('盈利交易累計比例','Cumulative winning trade share'),yTitle:text('正盈利累計比例','Cumulative positive profit share'),
          xaxis:{range:[0,1],tickformat:'.0%'},yaxis:{range:[0,1],tickformat:'.0%'},margin:{l:62,r:20,t:45,b:55},legend:{orientation:'h',x:0,y:1.16}})}
        config={plotConfig} className="trade-analysis-plot" useResizeHandler style={{width:'100%',height:'340px'}} />
}

/** Display only: all counts, concentration points and Gini come from the same native report. */
export function PerpetualTradeAnalysisCharts({report,language,onRendered,onError}: {
  report: AccountTradeReport; language: 'en'|'zh-Hant'; onRendered: (kind:'outcome'|'lorenz')=>void; onError:()=>void
}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const stats=report.statistics!
  const curve=report.positive_lorenz
  return <div className="trade-analysis-grid trade-analysis-outcomes" style={{display:'contents'}}><SharedTradeOutcome completed={stats.completed_count} winning={stats.winning_count} losing={stats.losing_count} flat={stats.breakeven_count} total={report.cycle_row_count} language={language} onRendered={() => onRendered('outcome')} onError={onError} /><div className="trade-analysis-panel trade-board-lorenz trade-board-main" style={{order:5}}><header className="trade-analysis-header"><h3>{text('盈利集中度','Profit concentration')} <InfoHint label={text('盈利集中度','Profit concentration')} body={text('比較盈利交易筆數與盈利金額的累計比例；曲線越偏離平均分佈參考，盈利越集中在少數交易。','Compares cumulative winning trades and profit. A curve farther from equal distribution means profits are concentrated in fewer trades.')} /></h3>
    <p className="trade-analysis-note" title={String(report.positive_gini)} data-testid="trade-report-positive-gini">{text('盈利吉尼係數（Gini）','Profit Gini')} <InfoHint label={text('盈利吉尼係數','Profit Gini')} body={text('衡量盈利在已平倉盈利交易之間的集中程度，值介於 0 與 1；值越高，盈利越集中。','Measures profit concentration among completed winning trades from 0 to 1; higher values mean greater concentration.')} />: {report.positive_gini == null ? text('未提供','Not provided') : report.positive_gini.toFixed(2)}</p></header>
    {curve ? <>

      <div data-testid="trade-report-positive-lorenz"><SharedProfitCurve points={curve.display_points} language={language} onRendered={() => onRendered('lorenz')} onError={onError} /></div>
      <details className="trade-analysis-method" data-testid="trade-concentration-method"><summary>{text('集中度計算方式','Concentration method')}</summary><AnalysisFlow label={text('盈利集中度計算','Profit concentration calculation')} steps={[text('全部已平倉盈利交易','All completed winning trades'),text('盈利由小到大','Profits sorted low to high'),text('累計盈利','Cumulative profit')]}/><p className="muted">{text('只含淨盈利大於零的交易；Gini 由全量精確累計金額的梯形面積計算，圖點僅作展示。','Only net-positive trades; Gini uses trapezoid area over full exact cumulative amounts, not display samples.')}</p><p data-testid="trade-report-lorenz-count">{text('盈利交易／圖點','Winning trades / chart points')}: {curve.positive_cycle_count} / {curve.display_points.length}</p></details>
    </> : <p data-testid="trade-report-lorenz-unavailable">{text('未提供：','Not provided: ')}{report.positive_lorenz_reason === 'no_positive_pnl'
      ? text('沒有已平倉盈利交易。','No completed winning trades.')
      : text('此正式報告尚未提供正盈利曲線與 Gini。','This report does not provide positive-profit Lorenz/Gini.')}</p>}
  </div></div>
}
