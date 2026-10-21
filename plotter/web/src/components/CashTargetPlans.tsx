import {useMemo,useState} from 'react'
import {cashTargetPlans,cashPlanReason} from './cashTargetPlanModel'
import {SectionCard} from './SectionCard'
import {InfoHint} from './InfoHint'
import {ResultSource} from './ResultSources'

export function CashTargetPlans({audit,verified,language}:{audit:unknown;verified:boolean;language:'en'|'zh-Hant'}) {
  const plans=useMemo(()=>verified?cashTargetPlans(audit):[],[audit,verified])
  const [page,setPage]=useState(1),[pageSize,setPageSize]=useState(10)
  const text=(zh:string,en:string)=>language==='zh-Hant'?zh:en
  if(!verified || !plans.length)return null
  const pages=Math.ceil(plans.length/pageSize),current=Math.min(page,pages)
  const visible=plans.slice((current-1)*pageSize,current*pageSize)
  return <SectionCard title={text('目標配置與調整計畫','Target allocation and adjustment plans')}
    subtitle={text('保存的計畫目標；不代表實際成交或持倉曝險。','Saved planning targets; not actual fills or position exposure.')}>
    <p>{text('計畫','Plans')}: {plans.length} <InfoHint label={text('計畫合併方式','Plan grouping')} body={text('同一交易日、相同原因及相同目標權重的多資產紀錄合併為一項計畫；同日不同計畫保留。未納入成交／准入紀錄。','Multi-asset rows sharing a session, reason and complete target weights are grouped; distinct same-session plans remain separate. Fill/admission records are excluded.')} /></p>
    <div className="data-table-wrap paged-table-wrap" style={{maxHeight:'24rem',overflow:'auto'}}>
      <table className="data-table" data-testid="cash-target-plans"><thead><tr>
        <th>{text('交易日','Session')}</th><th>{text('調整原因','Adjustment reason')}</th><th>{text('目標配置','Target allocation')}</th>
      </tr></thead><tbody>{visible.map((plan,index)=><tr key={(current-1)*pageSize+index}>
        <td>{plan.session}</td><td title={plan.reason}>{cashPlanReason(plan.reason,language)}</td>
        <td title={JSON.stringify({target_weights:plan.targetWeights,selection:plan.selections})}>{Object.entries(plan.targetWeights).map(([asset,value])=><div key={asset}>{asset} {(value*100).toFixed(2)}%</div>)}</td>
      </tr>)}</tbody></table>
    </div>
    <div className="pagination-row"><label>{text('每頁計畫 ','Plans per page ')}<select className="text-input text-input-compact" value={pageSize} onChange={event=>{setPageSize(Number(event.target.value));setPage(1)}}>{[10,20,50].map(size=><option key={size} value={size}>{size}</option>)}</select></label>
      <span>{current} / {pages}</span><button className="ghost-button" disabled={current<=1} onClick={()=>setPage(current-1)}>{text('上一頁','Previous')}</button><button className="ghost-button" disabled={current>=pages} onClick={()=>setPage(current+1)}>{text('下一頁','Next')}</button>
    </div>
    <ResultSource label={text('目標計畫與所選資產的原始紀錄','Original target plans and selection records')} data={{plans}} />
  </SectionCard>
}