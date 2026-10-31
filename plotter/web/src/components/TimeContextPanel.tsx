import {ResultSource} from './ResultSources'
import { SectionCard } from './SectionCard'
import { InfoHint } from './InfoHint'
import { useAppStore } from '../store'

type TimeContextPanelProps = { summary?: Record<string, any>; compact?: boolean; embedded?:boolean }

/** Presentation of saved facts only; unknown enums stay explicitly uninterpreted. */
export function timeContextRows(summary: Record<string, any>, language: 'en' | 'zh-Hant') {
  const zh = language === 'zh-Hant'
  const context = summary.time_context || {}
  const execution = context.execution || {}, decision = context.decision || {}
  const session = context.session || {}, timestamp = context.timestamp || {}
  const annualization = summary.annualization || {}
  const missing = zh ? '未提供' : 'Not provided'
  const unknown = zh ? '含義未解讀，請查看原始紀錄' : 'Meaning not interpreted; see source'
  const pick = (value: any, labels: Record<string, [string, string]>) =>
    !value ? missing : labels[String(value)]?.[zh ? 0 : 1] || unknown
  const frequency = (stream: any) => {
    const spec = stream.bar_spec || {}, step = Number(spec.step)
    const units: Record<string, [string, string]> = { second: ['秒', 'second'], minute: ['分鐘', 'minute'], hour: ['小時', 'hour'], day: ['日', 'day'], week: ['週', 'week'] }
    const unit = units[spec.unit]
    return Number.isFinite(step) && step > 0 && unit
      ? `${step} ${unit[zh ? 0 : 1]}${!zh && step !== 1 ? 's' : ''}` : spec.unit ? unknown : missing
  }
  const source = (stream: any) => {
    const item = stream.source || {}
    const kind = pick(item.kind, { external: ['外部資料', 'External data'], derived: ['由其他 K 線彙整', 'Aggregated from other bars'] })
    return [kind, item.provider_id].filter(Boolean).join(' · ')
  }
  const conventions: Record<string, [string, string]> = { bar_close: ['K 線收盤時間', 'Bar close time'], bar_open: ['K 線開盤時間', 'Bar open time'] }
  const availability: Record<string, [string, string]> = { bar_close: ['K 線收盤時可用', 'Available at bar close'], bar_open: ['K 線開盤時可用', 'Available at bar open'] }
  const semantics = (stream: any) => [pick(stream.timestamp_semantics?.timestamp_convention, conventions), pick(stream.timestamp_semantics?.availability_policy, availability)].join('；')
  const same = Boolean(execution.stream_id && execution.stream_id === decision.stream_id)
  const standard = timestamp.time_standard === 'UTC' ? 'UTC' : timestamp.time_standard ? unknown : missing
  const calendar = pick(session.calendar_id, { CRYPTO_24_7: ['全天候交易（每週 7 天）', '24/7 trading'], XNYS: ['紐約證券交易所日曆', 'New York Stock Exchange calendar'], XKRX: ['韓國交易所日曆', 'Korea Exchange calendar'] })
  const scope = pick(session.session_scope, { '24x7': ['全天候', '24/7'], regular: ['一般交易時段', 'Regular session'], regular_session: ['一般交易時段', 'Regular session'] })
  const label = pick(session.session_label_policy, { utc_date: ['按 UTC 日期歸屬交易日', 'Session labeled by UTC date'], exchange_local_date: ['按交易所當地日期歸屬交易日', 'Session labeled by exchange local date'] })
  const recognized = ['metrics_annualization.v1', 'perpetual_nav_annualization.v1'].includes(annualization.schema_version)
  const number = (value: any) => typeof value === 'number' && Number.isFinite(value)
  const periods = recognized && number(annualization.periods_per_year) && annualization.periods_per_year > 0
    ? `${annualization.periods_per_year} ${zh ? '期／年' : 'periods/year'}` : recognized ? missing : annualization.schema_version ? unknown : missing
  const rate = recognized && number(annualization.risk_free_rate_annual)
    ? new Intl.NumberFormat(language, { style: 'percent', minimumFractionDigits: 2, maximumFractionDigits: 2 }).format(annualization.risk_free_rate_annual) : recognized ? missing : annualization.schema_version ? unknown : missing
  const basis = pick(annualization.basis, { shared_account_source_availability: ['依共享帳戶的來源可用時間', 'Shared account source availability'], source_sessions: ['依來源交易時段', 'Source sessions'], session_close_projection: ['依每個交易時段最後一次帳戶估值', 'Based on the last account valuation in each trading session'] })
  return [
    { label: zh ? '執行 K 線' : 'Execution bars', value: `${frequency(execution)} · ${source(execution)}` },
    { label: zh ? '決策 K 線' : 'Decision bars', value: same ? (zh ? '與執行 K 線相同' : 'Same as execution bars') : `${frequency(decision)} · ${source(decision)}` },
    { label: zh ? '時間與可用性' : 'Time and availability', value: `${standard} · ${semantics(execution)}${same ? '' : `；${zh ? '決策：' : 'Decision: '}${semantics(decision)}`}`, hint: zh ? '時間標記說明 K 線代表哪個時刻；可用時間說明資料何時可供決策使用。這些欄位不代表成交價或完整評分期間。' : 'Timestamp and availability describe bar time and when data can be used; they do not specify fill price or a complete scoring window.' },
    { label: zh ? '交易時段' : 'Session', value: [calendar, session.timezone || missing, scope, label].join(' · ') },
    { label: zh ? '年化基礎' : 'Annualization basis', value: `${periods} · ${basis}`, hint: zh ? '期／年與無風險率是這份結果保存的年化參數；顯示值經格式化，原始精度在下方紀錄。年化參數不證明資料涵蓋完整一年。' : 'These are saved annualization parameters, not proof of a complete year of observations. Exact values remain below.' },
    { label: zh ? '年化無風險率' : 'Annual risk-free rate', value: rate },
  ]
}

export function TimeContextPanel({ summary = {}, compact = true, embedded=false }: TimeContextPanelProps) {
  const language = useAppStore((state) => state.language)
  const context = summary.time_context || {}
  if (!context.execution?.stream_id || !context.decision?.stream_id) return null
  const rows = timeContextRows(summary, language)
  const contents = <>
        {rows.map(row => <div className="metrics-strategy-line" key={row.label}>
          <span>{row.label} {row.hint ? <InfoHint label={row.label} body={row.hint} /> : null}</span>
          <strong>{row.value}</strong>
        </div>)}
        <ResultSource label={language==='zh-Hant'?'時間與年化來源':'Time and annualization source'} data={{time_context:context,annualization:summary.annualization}} />
  </>
  if (embedded) return <div className="time-context-facts" data-testid="time-context-panel">{contents}</div>
  if (compact) {
    const time = rows[2].value.startsWith('UTC · ') ? 'UTC' : rows[2].value
    const preview = [rows[0].value.split(' · ')[0], time, rows[4].value.split(' · ')[0]].join(' | ')
    return <details className="metrics-strategy-summary time-context-panel time-context-compact" data-testid="time-context-panel">
        <summary className="time-context-toggle"><span className="time-context-chevron" aria-hidden="true">▸</span><span>{language==='zh-Hant'?'時間設定':'Time basis'}</span><strong title={preview}>{preview}</strong></summary>
        <div className="rules-body">{contents}</div>
      </details>
  }
  return (
    <SectionCard title={language === 'zh-Hant' ? '回測時間與績效計算' : 'Backtest timing and performance calculations'}>
      <div className="metrics-strategy-summary time-context-panel" data-testid="time-context-panel">
        {contents}
      </div>
    </SectionCard>
  )
}
