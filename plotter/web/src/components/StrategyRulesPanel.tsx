import {TimeContextPanel} from './TimeContextPanel'
import {ResultSource} from './ResultSources'
import type { Language } from '../i18n'
import { useAppStore } from '../store'
import { configuredCostSummary, localizeExecutionSummary, savedStrategySummaryValue } from '../strategyPresentation'

type StrategyRulesPanelProps = {
  summary?: Record<string, any>
  loading?: boolean
  className?: string
  includeTime?:boolean
  timeSummary?:Record<string,any>
  collapsible?: boolean
}

const strategyRulesCopy = {
  en: {
    title: 'Strategy Rules',
    asset: 'Asset',
    mode: 'Mode',
    workflow: 'Workflow',
    execution: 'Execution',
    costs: 'Configured Costs',
    entry: 'Entry',
    exit: 'Exit',
    domain: 'Parameter Range',
    calendar: 'Trading Calendar',
    unavailable: 'Not provided',
    loading: 'Loading...',
  },
  'zh-Hant': {
    title: '策略規則',
    asset: '標的',
    mode: '模式',
    workflow: '流程',
    execution: '執行',
    costs: '設定成本',
    entry: '入場',
    exit: '出場',
    domain: '參數範圍',
    calendar: '交易日曆',
    unavailable: '未提供',
    loading: '載入中...',
  },
} as const

export function hasRenderableStrategySummary(summary: any) {
  if (!summary) return false
  return [
    'asset_label',
    'period_label',
    'mode_label',
    'workflow_label',
    'execution_label',
    'cost_label',
    'entry_rule',
    'exit_rule',
    'parameter_domain_label',
  ].some((key) => String(summary?.[key] || '').trim())
}

function strategyRuleValue(summary: any, key: string, loading: boolean, unavailable: string, loadingText: string) {
  const value = String(summary?.[key] || '').trim()
  if (value) return value
  return loading ? loadingText : unavailable
}

function visibleValues(values: string[], unavailable: string, loadingText: string) {
  return values.filter((value) => value && value !== unavailable && value !== loadingText)
}

export function localizeStrategyRuleValue(key: string, rawValue: string, language: Language) {
  const formatted=key==='cost_label'?configuredCostSummary(rawValue,language):rawValue
  if (language !== 'zh-Hant' || ['載入中...','載入中…','未提供'].includes(rawValue)) return formatted
  if (key === 'execution_label' && rawValue.trim() === 'exact_next_bar') return '下一根 K 線執行'
  if (key === 'calendar_label' && rawValue.trim() === 'CRYPTO_24_7') return '全天候交易（每週 7 天，UTC）'
  if (key === 'frequency_label') {
    const interval = /^(\d+)\s+(second|minute|hour|day|week)s?$/i.exec(rawValue.trim())
    if (interval) return `${interval[1]} ${{second:'秒',minute:'分鐘',hour:'小時',day:'日',week:'週'}[interval[2].toLowerCase() as 'second'|'minute'|'hour'|'day'|'week']}`
    return '此頻率格式的含義未確定'
  }
  if (key === 'period_label') {
    const iso = /\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})/g
    const matches = rawValue.match(iso)
    if (matches) {
      const valid = matches.every(value => {
        const calendar = new Date(value.slice(0,10)+'T00:00:00Z')
        return Number.isFinite(new Date(value).getTime()) && Number.isFinite(calendar.getTime()) && calendar.toISOString().slice(0,10) === value.slice(0,10)
      })
      return valid ? rawValue.replace(iso, value => new Date(value).toISOString().slice(0,16).replace('T',' ')+' UTC').replace(/\s*(?:->|→)\s*/g,' 至 ').replace(/\blatest available\b/gi,'最新可用') : '期間未提供有效日期'
    }
  }
  if (['execution_label','calendar_label'].includes(key) && /^[A-Z0-9]+(?:_[A-Z0-9]+)+$/i.test(rawValue.trim())) return key === 'execution_label' ? '此執行代碼的含義未確定' : '此日曆代碼的含義未確定'
  let value = localizeExecutionSummary(key, formatted, language)
  if (['entry_rule','exit_rule','parameter_domain_label',''].includes(key)) {
    const knownKeys: Record<string,string> = {cross_decision:'交叉訊號決策',kospi_return:'KOSPI 報酬',month_week:'每月序位',weekday:'星期',one_bar_drop_pct:'單根 K 線跌幅（%）'}
    value = value.replace(/\b(cross_decision|kospi_return|month_week|weekday|one_bar_drop_pct)\b/g, token => knownKeys[token])
  }
  const normalized = value.trim().toLowerCase().replace(/_/g,' ')
  const exactZh: Record<string, string> = {
    'single-asset signal strategy': '單資產訊號策略',
    'multi-asset portfolio': '多資產投資組合',
    'multi-asset signal portfolio': '多資產訊號投資組合',
    'selection timing portfolio': '標的選擇與擇時組合',
    'allocation portfolio': '資產配置組合',
    'rotation portfolio':'資產輪動組合',
    'pair spread portfolio':'配對價差組合',
    'multi leg event portfolio':'多資產事件組合',
    'calendar event portfolio':'日曆事件組合',
    'calendar/session event trading': '日曆 / 交易時段事件策略',
    'parameter matrix': '參數矩陣',
    'single backtest': '單次回測',
    'portfolio backtest': '投資組合回測',
    'walk-forward analysis': '前向分析 (WFA)',
    'rolling validation': '前向分析 (WFA)',
    'signal close for next bar at close to close': '訊號於收盤確認，下一根 K 線以收盤價執行',
    'next bar after signal at open': '訊號後下一根 K 線開盤執行',
    'signal bar at open': '訊號當根 K 線開盤執行',
    'signal bar at close': '訊號當根 K 線收盤執行',
    'rebalance on signal.change': '訊號狀態改變時才交易',
    'rebalance on calendar.every_session': '每個交易日檢查並再平衡',
    'rebalance on calendar.year_start': '每年第一個交易日再平衡',
    'replaced or resized at next rebalance': '於下一次再平衡時替換或調整持倉',
    'fixed weights': '固定權重',
  }
  if (exactZh[normalized]) return exactZh[normalized]

  if (key === 'asset_label' || key === 'period_label') {
    return value
      .replace(/\blatest available\b/gi, '最新可用')
      .replace(/\bassets\b/gi, '個標的')
  }

  if (key === 'cost_label') {
    return value
      .replace(/\btransaction[_ ]cost\b/gi, '交易成本')
      .replace(/\bslippage\b/gi, '滑價')
      .replace(/\bshort_borrow_rate_annual\b/gi, '年化融券費率')
      .replace(/\bborrow_day_count\s*[:=]\s*(\d+)\b/gi, '借券計息日數基準：$1')
      .replace(/;/g, '；')
  }

  if (key === 'parameter_domain_label') {
    if (value === 'No tunable parameter domain recorded.') return '未記錄可調整的參數範圍。'
    return value
      .replace(/:\s*/g, '：')
      .replace(/\bto\b/gi, '至')
      .replace(/\bstep\b/gi, '每次')
      .replace(/\brank_by\b/gi, '排序依據')
      .replace(/\btop_n\b/gi, '選取數量')
      .replace(/\bposition_limit\b/gi, '持倉上限')
  }

  if (key === 'entry_rule' || key === 'exit_rule') {
    value = value.replace(
      /^For ([A-Z0-9_,\s-]+), target 100% ([A-Z0-9]+) when its close is above its own SMA$/i,
      '$1 收盤價高於自身 SMA 時，目標持倉為 100% $2',
    )
    value = value.replace(
      /^For ([A-Z0-9_,\s-]+) and ([A-Z0-9_,\s-]+), target the asset when its close is above its own SMA$/i,
      '$1 與 $2 收盤價高於自身 SMA 時，將該資產納入目標持倉',
    )
    value = value.replace(
      /^Move to cash when ([A-Z0-9]+) close is below its own SMA$/i,
      '$1 收盤價低於自身 SMA 時轉為現金',
    )
    value = value.replace(
      /^Set the asset back to cash when its close is below its own SMA$/i,
      '資產收盤價低於自身 SMA 時轉為現金',
    )
    value = value.replace(
      /^Short ([A-Z0-9]+) at the open on dates listed in ([^;]+);\s*skip non-trading dates$/i,
      '$1 在 $2 列出的日期開盤放空；非交易日會略過',
    )
    value = value.replace(/^after 0 bars\s*->\s*/i, '當期改為 ').replace(/([A-Z0-9_.:-]+)=(-?\d+(?:\.\d+)?%)/g, '$1 $2')
    value = value.replace(/^Close the short at the same session close$/i, '同一交易時段收盤平倉')
    value = localizeStrategyRuleValue('', value, language)
  }

  return value
}

export function allocationRuleValue(summary: Record<string, any>, kind: 'Allocation'|'Rebalance', language: Language): string {
  const steps=Array.isArray(summary.logic_steps)?summary.logic_steps:[]
  const step=steps.find(item=>String(item?.kind||'').toLowerCase()===kind.toLowerCase())
  const value=typeof step?.detail==='string'?step.detail.trim():''
  if(language!=='zh-Hant')return value
  if(kind==='Rebalance') {
    const timing=value.replace(/^(?:trigger:\s*)?(?:op:\s*)?/i,'').toLowerCase().replace(/_/g,' ')
    const labels:Record<string,string>={'calendar.every session':'每個交易日再平衡','calendar.month end':'每月最後一個交易日再平衡','calendar.month start':'每月第一個交易日再平衡'}
    if(labels[timing])return labels[timing]
  }
  if(kind==='Rebalance' && /^(?:trigger:\s*)?(?:op:\s*)?calendar\.year[_ ]start$/i.test(value))return '每年第一個交易日再平衡'
  const percentWeights = value.replace(/\b(position limit|long gross exposure|short gross exposure):\s*(-?\d+(?:\.\d+)?)(?=\s*(?:;|$))/gi, (_match: string, label: string, weight: string) => `${label}: ${(Number(weight)*100).toFixed(2)}%`)
  return kind==='Allocation'?percentWeights.replace(/\bmethod:\s*equal[_ ]weight[_ ]long[_ ]short\b/gi,'多空兩側各自等權配置').replace(/\bmethod:\s*equal[_ ]weight\b/gi,'等權配置').replace(/\bposition limit:\s*/gi,'單一持倉上限：').replace(/\blong gross exposure:\s*/gi,'多頭總曝險：').replace(/\bshort gross exposure:\s*/gi,'空頭總曝險：').replace(/\bmethod:\s*fixed[_ ]weights\b/gi,'固定權重').replace(/\bweights:\s*/gi,'目標權重：').replace(/\bcash policy:\s*keep unallocated cash\b/gi,'未配置資金保留現金'):value
}

export function headerSummaryValue(summary: Record<string, any>, key: string, language: Language) {
  const value = savedStrategySummaryValue(summary, key, language)
  if ((key === 'entry_rule' || key === 'exit_rule') && value === (language === 'zh-Hant' ? '保存的訊號資料不足，無法提供完整規則' : 'Saved signal evidence is insufficient for a complete rule')) {
    return language === 'zh-Hant' ? '此摘要未提供完整訊號步驟；請查看候選詳情' : 'This summary lacks complete signal steps; see candidate details'
  }
  return value
}

export function hasOpenEndedSourcePeriod(value: unknown) {
  return typeof value === 'string' && /(?:\blatest available\b|最新可用)/i.test(value)
}

export function StrategyRulesPanel({ summary = {}, loading = false, className = '', collapsible = false, includeTime=false, timeSummary=summary }: StrategyRulesPanelProps) {
  const language = useAppStore((state) => state.language)
  const copy = strategyRulesCopy[language]
  if(loading)return <div className={`metrics-strategy-summary ${className}`} role="status">{copy.loading}</div>
  const allocation=summary.strategy_profile_id==='allocation_portfolio'
  const selection=['selection_timing_portfolio','rotation_portfolio'].includes(summary.strategy_profile_id)
    && Array.isArray(summary.logic_steps) && summary.logic_steps.some((step:any)=>String(step?.kind).toLowerCase()==='selection')
  const portfolioRules=allocation||selection
  const stepValue=(kind:string)=>{
    const step=(Array.isArray(summary.logic_steps)?summary.logic_steps:[]).find((item:any)=>String(item?.kind||'').toLowerCase()===kind.toLowerCase())
    if(typeof step?.detail!=='string')return copy.unavailable
    if(language!=='zh-Hant')return step.detail
    return step.detail.replace(/\beligible:\s*/gi,'符合條件：').replace(/\bright field:\s*/gi,'比較欄位：')
      .replace(/\bfield:\s*/gi,'欄位：').replace(/\brank by:\s*/gi,'排序依據：').replace(/\brank order:\s*desc\b/gi,'由高至低排序')
      .replace(/\brank order:\s*asc\b/gi,'由低至高排序').replace(/\blong top n:\s*/gi,'做多排名最高的數量：').replace(/\bshort bottom n:\s*/gi,'做空排名最低的數量：').replace(/\btie breaker:\s*symbol\b/gi,'同分時依代號排序').replace(/\btop n:\s*/gi,'選取數量：').replace(/\bop:\s*gt\b/gi,'高於')
      .replace(/\bop:\s*lt\b/gi,'低於').replace(/\bclose\b/gi,'收盤價').replace(/\breturn momentum\b/gi,'報酬動能').replace(/\bsma filter\b/gi,'SMA 濾網')
  }
  const valueFor = (key: string, useLoading = loading) =>
    localizeStrategyRuleValue(key, (!useLoading?headerSummaryValue(summary,key,language):undefined)
      ?? strategyRuleValue(summary, key, useLoading, copy.unavailable, copy.loading), language)
  const periodVisible = !hasOpenEndedSourcePeriod(summary.period_label)
  const context = visibleValues([
    valueFor('asset_label'),
    periodVisible ? valueFor('period_label') : '',
    valueFor('frequency_label'),
  ], copy.unavailable, copy.loading)
  const calendar = visibleValues([
    valueFor('calendar_label', false),
    valueFor('timezone_label', false),
  ], copy.unavailable, copy.loading)

  const rules = (
    <>
      <div className="metrics-strategy-line">
        <span>{copy.asset}</span>
        <strong title={[summary.asset_label,periodVisible ? summary.period_label : null,summary.frequency_label].filter(Boolean).join(' | ')}>{context.length ? context.join(' | ') : valueFor('asset_label')}</strong>
      </div>
      <div className="metrics-strategy-line">
        <span>{copy.mode}</span>
        <strong title={String(summary.mode_label||'')}>{valueFor('mode_label')}</strong>
      </div>
      <div className="metrics-strategy-line">
        <span>{copy.workflow}</span>
        <strong>{valueFor('workflow_label')}</strong>
      </div>
      <div className="metrics-strategy-line">
        <span>{copy.execution}</span>
        <strong title={String(summary.execution_label||'')}>{valueFor('execution_label')}</strong>
      </div>
      {!includeTime && <div className="metrics-strategy-line">
        <span>{copy.costs}</span>
        <strong title={String(summary.cost_label||'')}>{valueFor('cost_label')}</strong>
      </div>}
      <div className={includeTime?"settings-rule-flow":"rules-body"}>
      {selection ? <div className="metrics-strategy-line settings-rule-node"><span>{language==='zh-Hant'?'選擇條件':'Selection criteria'}</span><strong title={String((summary.logic_steps||[]).find((item:any)=>item.kind==='Selection')?.detail||'')}>{stepValue('Selection')}</strong></div> : null}
      <div className="metrics-strategy-line settings-rule-node">
        <span>{portfolioRules?(language==='zh-Hant'?'目標配置':'Target allocation'):copy.entry}</span>
        <strong title={String(summary.entry_rule||'')}>{portfolioRules?allocationRuleValue(summary,'Allocation',language)||copy.unavailable:valueFor('entry_rule')}</strong>
      </div>
      <div className="metrics-strategy-line settings-rule-node">
        <span>{portfolioRules?(language==='zh-Hant'?'再平衡時機':'Rebalance timing'):copy.exit}</span>
        <strong title={String(summary.exit_rule||'')}>{portfolioRules?allocationRuleValue(summary,'Rebalance',language)||copy.unavailable:valueFor('exit_rule')}</strong>
      </div>
      </div>
      <div className="metrics-strategy-line">
        <span>{copy.domain}</span>
        <strong title={String(summary.parameter_domain_label||'')}>{summary.workflow_id === 'single_backtest' && !String(summary.parameter_domain_label ?? '').trim()
          ? language === 'zh-Hant' ? '本次沒有參數搜尋' : 'No parameter search in this run'
          : valueFor('parameter_domain_label')}</strong>
      </div>
      {calendar.length ? (
        <div className="metrics-strategy-line">
          <span>{copy.calendar}</span>
          <strong title={[summary.calendar_label,summary.calendar_id,summary.timezone_label,summary.timezone].filter(Boolean).join(' | ')}>{calendar.join(' | ')}</strong>
        </div>
      ) : null}
      {!loading && hasRenderableStrategySummary(summary) ? <ResultSource label={language==='zh-Hant'?'設定摘要':'Configuration summary'} data={{strategy_profile_id:summary.strategy_profile_id,period_label:summary.period_label,parameter_domain_label:summary.parameter_domain_label,mode_label:summary.mode_label,execution_label:summary.execution_label,
          calendar_id:summary.calendar_id,calendar_label:summary.calendar_label,timezone:summary.timezone,timezone_label:summary.timezone_label,frequency_label:summary.frequency_label,cost_label:summary.cost_label,entry_rule:summary.entry_rule,exit_rule:summary.exit_rule,logic_steps:summary.logic_steps}} /> : null}
    </>
  )

  const title=includeTime?(language==='zh-Hant'?'策略與回測設定':'Strategy and backtest settings'):copy.title
  const content=includeTime?<div className="settings-layout"><section><h4>{language==='zh-Hant'?'交易規則':'Trading rules'}</h4>{rules}</section><section><h4>{language==='zh-Hant'?'時間與成本':'Time and costs'}</h4><div className="metrics-strategy-line"><span>{copy.costs}</span><strong title={String(summary.cost_label||'')}>{valueFor('cost_label')}</strong></div><TimeContextPanel summary={timeSummary} embedded /></section></div>:rules
  if (collapsible) {
    const preview = visibleValues([valueFor('asset_label'), valueFor('frequency_label'), valueFor('mode_label')], copy.unavailable, copy.loading).join(' | ')
    return (
      <details className={`metrics-strategy-summary metrics-strategy-disclosure ${className}`} data-private-strategy>
        <summary className="rules-toggle" title={preview}>
          <span>{title}</span>
        </summary>
        <div className="rules-body">{content}</div>
      </details>
    )
  }
  return <div className={`metrics-strategy-summary ${className}`} data-private-strategy>
    <div className="metrics-header-label">{title}</div>
    {content}
  </div>
}
