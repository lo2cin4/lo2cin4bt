import type { Language } from '../i18n'

export type RunLogEvent = {
  schema_version: 'run_log_event.v1'
  timestamp_utc: string
  stage: string
  message: string
  text?: string
}

type LogLabelFormatter = (value: unknown, language: Language) => string

type JobLogSource = {
  log_events?: unknown[]
  logs?: unknown[]
}

export function selectJobLogEntries(job: JobLogSource, limit = 8): unknown[] {
  const structured = Array.isArray(job.log_events) ? job.log_events : []
  const compatible = Array.isArray(job.logs) ? job.logs : []
  const source = structured.length ? structured : compatible
  const boundedLimit = Math.max(1, Math.trunc(limit))
  return source.slice(-boundedLimit)
}

const fallbackStageLabels: Record<string, string> = {
  dataloader: '資料載入',
  config_validation: '設定驗證',
  backtester: '回測',
  metricstracker: '績效指標',
  statanalyser: '統計分析',
  app_export: '應用匯出',
  valid: '結果驗證',
  failed: '失敗',
}

function fallbackLogLabel(value: unknown, language: Language) {
  const raw = String(value ?? '').trim()
  if (language !== 'zh-Hant') return raw
  const bracketed = raw.match(/^\[([^\]]+)\]\s*(.*)$/)
  if (!bracketed) return raw
  const stage = fallbackStageLabels[bracketed[1]] || bracketed[1]
  return bracketed[2] ? `[${stage}] ${bracketed[2]}` : `[${stage}]`
}

function isRunLogEvent(value: unknown): value is RunLogEvent {
  if (!value || typeof value !== 'object') return false
  const event = value as Record<string, unknown>
  return event.schema_version === 'run_log_event.v1'
    && typeof event.timestamp_utc === 'string'
    && typeof event.stage === 'string'
    && typeof event.message === 'string'
}

export function formatRunLogLine(
  value: unknown,
  language: Language,
  timeZone?: string,
  labelFormatter: LogLabelFormatter = fallbackLogLabel,
) {
  if (!isRunLogEvent(value)) return labelFormatter(value, language)
  const timestamp = new Date(value.timestamp_utc)
  const legacyText = `[${value.stage}] ${value.message}`
  if (Number.isNaN(timestamp.getTime())) return labelFormatter(legacyText, language)
  const localTime = new Intl.DateTimeFormat(
    language === 'zh-Hant' ? 'zh-HK' : 'en-GB',
    {
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hour12: false,
      ...(timeZone ? { timeZone } : {}),
    },
  ).format(timestamp)
  return `[${localTime}] ${labelFormatter(legacyText, language)}`
}
