import {useMemo,useState} from 'react'
import {cashTargetPlans,cashPlanReason,sampleCashTargetPlans} from './cashTargetPlanModel'
import {SectionCard} from './SectionCard'
import {InfoHint} from './InfoHint'
import {ResultSource} from './ResultSources'
import {Plot} from './LazyPlot'
import {makeChartLayout,plotConfig} from '../chartTheme'

export function CashTargetPlans({audit,verified,language}:{audit:unknown;verified:boolean;language:'en'|'zh-Hant'}) {
  const plans=useMemo(()=>verified?cashTargetPlans(audit):[],[audit,verified])
  const chartPlans=useMemo(()=>sampleCashTargetPlans(plans),[plans])
  const assets=useMemo(()=>[...new Set(plans.flatMap(plan=>Object.keys(plan.targetWeights)))].sort(),[plans])
  const [page,setPage]=useState(1),[pageSize,setPageSize]=useState(10)
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  if(!verified || !plans.length)return null
  const pages=Math.ceil(plans.length/pageSize),current=Math.min(page,pages)
  const visible=plans.slice((current-1)*pageSize,current*pageSize)
  return <SectionCard title={text('配置調整','Allocation adjustments')}>
    <div className="allocation-layout"><div className="allocation-table">
    <div className="data-table-wrap paged-table-wrap" >
      <table className="data-table"><thead><tr>
        <th>{text('交易日','Session')}</th><th>{text('原因','Reason')}</th><th>{text('目標配置','Targets')}</th>
      </tr></thead><tbody>{visible.map((plan,index)=><tr key={(current-1)*pageSize+index}>
        <td>{plan.session}</td><td title={plan.reason}>{cashPlanReason(plan.reason,language)}</td>
        <td title={JSON.stringify(plan.sourceRows.map(row=>row.selection))}><div className="allocation-targets">{Object.entries(plan.targetWeights).map(([asset,value])=><span key={asset}>{asset} {(value*100).toFixed(2)}%</span>)}</div></td>
      </tr>)}</tbody></table>
    </div>
    <div className="pagination-row"><label>{text('每頁計畫 ','Plans per page ')}<select className="text-input text-input-compact" value={pageSize} onChange={event=>{setPageSize(Number(event.target.value));setPage(1)}}>{[10,20,50].map(size=><option key={size} value={size}>{size}</option>)}</select></label>
      <span>{current} / {pages}</span>{[-1,1].map(direction=><button key={direction} className="ghost-button" disabled={direction<0?current<=1:current>=pages} onClick={()=>setPage(current+direction)}>{direction<0?text('上一頁','Previous'):text('下一頁','Next')}</button>)}
    </div>
    </div><div className="allocation-chart">    <h3>{text('目標持倉比例','Target position weights')} <InfoHint label={text('計畫顯示','Plan display')} body={text(`顯示策略希望持有的比例；實際持倉可能受成交、費用及資金限制影響。同日同因同權重合併；不同計畫保留，不含成交／准入。圖表 ${chartPlans.length}／${plans.length} 個計畫，取樣時保留首末；表格可分頁查看完整計畫。`,`Shows the intended holdings; actual positions may be affected by fills, costs and available capital. Equal session/reason/targets are grouped; other plans remain, excluding fills/admissions. The chart shows ${chartPlans.length} of ${plans.length} plans, retaining endpoints when sampled. The paged table contains all plans.`)} /></h3>
    <Plot data={assets.map(asset=>({type:'scatter',mode:'lines',name:asset,
      x:chartPlans.map(plan=>plan.session),y:chartPlans.map(plan=>plan.targetWeights[asset]??null),
      connectgaps:false,line:{shape:'hv'},
      hovertemplate:'%{x}<br>%{fullData.name}: %{y:.2%}<extra></extra>'}))}
      layout={makeChartLayout({yaxis:{tickformat:'.2%'}})}
      config={plotConfig} className="plot-card" useResizeHandler style={{width:'100%',height:'320px'}} />
    </div></div>
    <ResultSource label={text('當頁原始來源','Page sources')} data={{plans:visible,totalPlans:plans.length,page:current,pageSize}} />
  </SectionCard>
}
