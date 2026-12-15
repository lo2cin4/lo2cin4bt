import type {CSSProperties, ReactNode} from 'react'
import { memberEmbed } from '../memberEmbed'

/** Display order and copy only; callers own verified values, formatting and help. */
export const STRATEGY_PERFORMANCE_METRICS = [
  {key:'total_return',zh:'總報酬',en:'Total return',overviewLabel:'Total Return'},
  {key:'cagr',zh:'年化報酬',en:'Annualized return',overviewLabel:'CAGR'},
  {key:'max_drawdown',zh:'最大回撤',en:'Maximum drawdown',overviewLabel:'Max Drawdown'},
  {key:'sharpe',zh:'夏普比率',en:'Sharpe',overviewLabel:'Sharpe'},
  {key:'sortino',zh:'Sortino 比率',en:'Sortino',overviewLabel:'Sortino'},
  {key:'calmar',zh:'卡瑪比率',en:'Calmar',overviewLabel:'Calmar'},
  {key:'annualized_std',zh:'年化波動率',en:'Annualized volatility',overviewLabel:'Annualized Std'},
  {key:'std',zh:'波動率',en:'Volatility',overviewLabel:'Std'},
  {key:'average_drawdown',zh:'平均回撤',en:'Average drawdown',overviewLabel:'Average Drawdown'},
] as const

export type StrategyPerformanceMetric = {
  key:string; label:ReactNode; value:ReactNode; title?:string; testId?:string; tone?:string; available?:boolean
  metadata?: { 'data-metric': string; 'data-metric-id': string; title?: string }
  note?: ReactNode
}

/** No numeric coercion or finance calculation: render exactly what the caller supplies. */
export function StrategyPerformanceMetrics({metrics,testId,privateStrategy=false,grouped=false}:{
  metrics:StrategyPerformanceMetric[]; testId?:string; privateStrategy?:boolean; grouped?:boolean
}) {
  const primary=['total_return','cagr','max_drawdown','sharpe']
  const shown=memberEmbed && !grouped ? metrics.filter(({value,available}) => available ?? (
    value != null && (typeof value !== 'number' || Number.isFinite(value))
    && (typeof value !== 'string' || !['','—','-','–','NaN','undefined','null'].includes(value.trim()))
  )) : metrics
  const primaryMetrics=grouped ? shown : shown.filter(item=>primary.includes(item.key))
  const secondary=grouped ? [] : shown.filter(item=>!primary.includes(item.key))
  const otherMetrics=[...primaryMetrics,...secondary].filter(item=>item.key!=='total_return')
  const last=memberEmbed && otherMetrics.length%2===1 ? otherMetrics[otherMetrics.length-1] : undefined
  const render=(item:StrategyPerformanceMetric)=><div className={`strategy-performance-metric${item.key==='total_return'?' strategy-performance-lead':''}${item===last?' strategy-performance-fill-row':''}`} key={item.key} data-metric-key={item.key} {...item.metadata}>
    <div className="strategy-performance-label">{item.label}</div>
    <strong className={`strategy-performance-value ${item.tone||''}`} title={item.title} data-testid={item.testId}>{item.value}</strong>
    {item.note}
  </div>
  return <div className="strategy-performance" style={{'--cols':secondary.length||5} as CSSProperties} data-testid={testId} data-private-strategy={privateStrategy||undefined}>
    <div className="strategy-performance-primary">{primaryMetrics.map(render)}</div>
    {!grouped && <div className="strategy-performance-secondary">{secondary.map(render)}</div>}
  </div>
}
