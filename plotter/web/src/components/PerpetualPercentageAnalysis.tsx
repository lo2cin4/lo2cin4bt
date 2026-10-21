import { InfoHint } from './InfoHint'
import type {AccountTradeReport} from '../api'
import {Plot} from './LazyPlot'
import {makeChartLayout,plotConfig} from '../chartTheme'
import {percentageAnalysis,percentageReason} from './perpetualPercentage'

/** Display native aggregates only. Audit samples and page rows never enter these charts. */
export function PerpetualPercentageAnalysis({report,language,onRendered,onError,verifiedSourceHashes}:{
  report:AccountTradeReport;verifiedSourceHashes?:string[];language:'en'|'zh-Hant';onRendered:(kind:'percentage'|'acf')=>void;onError:()=>void
}) {
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  const p=percentageAnalysis(report,verifiedSourceHashes)
  const percent=(n:number)=>new Intl.NumberFormat(language,{style:'percent',minimumFractionDigits:2,maximumFractionDigits:2}).format(n)
  const cash=report.schema_version==='cash_trade_report.v1'
  const acf=p.available && p.acf.available?p.acf:null
  const bandTraces=acf?[1,-1].map(sign=>({type:'scatter' as const,mode:'lines' as const,name:(sign>0?'+':'−')+text('參考帶','Reference band'),
    x:acf.points.map(v=>v.lag),y:acf.points.map(()=>sign*acf.reference_band),line:{dash:'dash' as const}})):[]
  return <div data-testid="trade-percentage-analysis">
    <h3>{text('已平倉交易報酬','Completed trade returns')} <InfoHint label={text('交易報酬口徑','Trade return basis')} body={text('每筆已平倉交易以開倉成交金額為基準，計入保存的淨損益。這是交易報酬，未年化，也不是帳戶總報酬。','Each completed trade uses opening consideration as its basis and saved net PnL. These trade returns are not annualized or account total returns.')} /></h3><p className="muted">{text('已計入交易費用；未年化。','Trading fees included; not annualized.')}</p>
    <details data-testid="trade-percentage-method"><summary>{text('交易報酬計算口徑','Trade return method')}</summary><p>{cash ? text('週期原生已實現淨損益 ÷ 實際開倉成交毛額；費用已含於淨額，不是帳戶、股息總報酬或保證金報酬。','Original cycle realized net PnL ÷ actual opening gross consideration; fees are already in net PnL, not account, total-dividend or margin returns.') : text('含費用及資金費的週期已實現淨損益 ÷ 實際開倉部分名義本金；不是保證金報酬或年化。','Cycle realized net PnL including fees and funding ÷ actual opening-part notional; not margin returns or annualized returns.')}</p></details>
    {!p.available ? <p data-testid="trade-percentage-unavailable">{text('未提供：','Not provided: ')}{percentageReason(p.reason,language)}</p> : <>
      <p data-testid="trade-percentage-population">{text('全量已平倉週期／成交筆數','All completed cycles / fills')}: {p.completed_count} / {p.fill_row_count}</p>
      <div className="metric-grid metric-grid-tight">
        <div className="metric-card compact"><div className="metric-label">{text('平均盈利報酬','Mean winning return')} <InfoHint label={text('平均盈利報酬','Mean winning return')} body={text('只取已平倉且報酬為正的交易，計算其百分比報酬平均。','Mean percentage return of completed trades with positive returns.')} /></div><strong title={String(p.mean_winning_fraction)} data-testid="trade-percentage-mean-win">{p.mean_winning_fraction===null?text('未提供：沒有盈利週期','Not provided: no winning cycles'):percent(p.mean_winning_fraction)}</strong></div>
        <div className="metric-card compact"><div className="metric-label">{text('平均虧損報酬','Mean losing return')} <InfoHint label={text('平均虧損報酬','Mean losing return')} body={text('只取已平倉且報酬為負的交易，計算其百分比報酬平均。','Mean percentage return of completed trades with negative returns.')} /></div><strong title={String(p.mean_losing_fraction)} data-testid="trade-percentage-mean-loss">{p.mean_losing_fraction===null?text('未提供：沒有虧損週期','Not provided: no losing cycles'):percent(p.mean_losing_fraction)}</strong></div>
      </div>
      <h4>{text('百分比報酬分佈','Percentage return distribution')}</h4>
      {p.histogram.length ? <div data-testid="trade-percentage-histogram"><Plot
        onInitialized={()=>onRendered('percentage')} onUpdate={()=>onRendered('percentage')} onError={onError}
        data={[{type:'bar',x:p.histogram.map((_,i)=>i),y:p.histogram.map(b=>b.count),customdata:p.histogram.map(b=>percent(b.lower_fraction)+' → '+percent(b.upper_fraction)),hovertemplate:'%{customdata}<br>%{y}<extra></extra>'}]}
        layout={makeChartLayout({autosize:true,xTitle:text('淨報酬百分比區間','Net return percentage range'),yTitle:text('已平倉週期數','Completed cycle count'),
          xaxis:{type:'linear',tickmode:'array',tickvals:p.histogram.map((_,i)=>i).filter(i=>i===0||i===p.histogram.length-1||i%Math.ceil(p.histogram.length/4)===0),
            ticktext:p.histogram.filter((_,i)=>i===0||i===p.histogram.length-1||i%Math.ceil(p.histogram.length/4)===0).map(b=>new Intl.NumberFormat(language,{style:'percent',minimumFractionDigits:2,maximumFractionDigits:2}).format(b.lower_fraction)),tickangle:0,automargin:true},margin:{l:60,r:20,t:20,b:65}})}
        config={plotConfig} className="plot-card" useResizeHandler style={{width:'100%',height:'300px'}} />
      </div> : <p>{percentageReason('no_completed_cycles',language)}</p>}
      <h4>{text('交易報酬自相關（ACF）','Trade-return autocorrelation (ACF)')} <InfoHint label={text('交易報酬自相關','Trade-return autocorrelation')} body={text('比較平倉順序中相隔幾筆交易的報酬關聯。接近 1 表示同向，接近 -1 表示反向；這張圖不能證明策略有效。','Compares returns separated by a number of completed trades. Near 1 means positive association and near -1 negative association; this chart does not establish strategy validity.')} /></h4>
      {p.acf.available ? <>
        <p title={String(p.acf.available?p.acf.reference_band:undefined)} data-testid="trade-percentage-acf-band">{text('參考帶','Reference band')} <InfoHint label={text('自相關參考帶','Autocorrelation reference band')} body={text('用於觀察相關係數的參考範圍；超出或未超出都不能單獨作為統計顯著性的判決。','A reference range for correlations; being inside or outside it alone is not a statistical significance verdict.')} />: ±{p.acf.reference_band.toFixed(2)} · {text('僅供參考，不作顯著性判決。','Reference only; no significance verdict.')}</p>
        <div data-testid="trade-percentage-acf"><Plot onInitialized={()=>onRendered('acf')} onUpdate={()=>onRendered('acf')} onError={onError}
          data={[{type:'bar',name:'ACF',x:p.acf.points.map(v=>v.lag),y:p.acf.points.map(v=>v.correlation),hovertemplate:'lag %{x}: %{y:.2f}<extra></extra>'},
            ...bandTraces]}
          layout={makeChartLayout({autosize:true,xTitle:text('平倉順序落後期數','Lag in closing order'),yTitle:text('相關係數','Correlation'),xaxis:{dtick:1},yaxis:{range:[-1,1]},margin:{l:60,r:20,t:20,b:100},legend:{orientation:'h',x:0,y:-0.3}})}
          config={plotConfig} className="plot-card" useResizeHandler style={{width:'100%',height:'320px'}} /></div>
      </> : <p data-testid="trade-percentage-acf-unavailable">{text('ACF 未提供：','ACF not provided: ')}{percentageReason(p.acf.reason,language)}</p>}
      <details><summary>{text('百分比分析來源','Percentage analysis sources')}</summary>{Object.entries(p.source_hashes).map(([key,value])=><p key={key}>{key}: {value}</p>)}<pre>{JSON.stringify(p,null,2)}</pre></details>
    </>}
  </div>
}
