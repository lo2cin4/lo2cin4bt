import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link } from '../routing'

import { api, createBatchSocket, AppApiError } from '../api'
import { subscribeBatchSocket } from './batchSocketSubscriptions'
import { useCopy } from '../i18n'
import { SectionCard } from '../components/SectionCard'
import { StatusBadge } from '../components/StatusBadge'
import { StrategyConfigEditor } from '../components/StrategyConfigEditor'
import { useAppStore } from '../store'
import type { Language } from '../i18n'
import { badgeLabel, jobLogLineLabel, operationErrorLabel } from '../uiVocabulary'
import { formatStructuredProgressLabel } from './runProgress'
import { formatRunLogLine, selectJobLogEntries } from './runLogs'

type ConfigItem = {
  label: string
  display_label?: string
  filename?: string
  badges?: string[]
  catalog_kind?: string
  value: string
  config_mtime?: number
  summary: Record<string, unknown>
}

function configSortDate(item: ConfigItem) {
  const label = String(item.display_label || item.filename || item.label || '')
  const match = label.match(/(20\d{6})/)
  return match ? Number(match[1]) : 0
}

function compareConfigNewestFirst(left: ConfigItem, right: ConfigItem) {
  const dateDelta = configSortDate(right) - configSortDate(left)
  if (dateDelta !== 0) return dateDelta
  const mtimeDelta = Number(right.config_mtime || 0) - Number(left.config_mtime || 0)
  if (mtimeDelta !== 0) return mtimeDelta
  return String(right.display_label || right.filename || right.label || '').localeCompare(
    String(left.display_label || left.filename || left.label || ''),
  )
}

const zhLabelReplacements: Array<[RegExp, string]> = [
  [/\bPredictor Analysis\b/g, '因子分析'],
  [/\bFactor Analysis\b/g, '因子分析'],
  [/\bBacktests\b/g, '回測'],
  [/\bBacktest\b/g, '回測'],
  [/\bWalk-Forward\b/g, '前向分析 (WFA)'],
  [/\bRolling Windows\b/g, '前向分析視窗'],
  [/\bParameter Matrix\b/g, '參數矩陣'],
  [/\bSingle Backtest\b/g, '單次回測'],
  [/\bPortfolio Backtest\b/g, '投資組合回測'],
  [/\bPortfolio\b/g, '投資組合'],
  [/\bAllocation\b/g, '配置'],
  [/\bCalendar\b/g, '日曆'],
  [/\bPrice\b/g, '價格'],
  [/\bFactor\b/g, '因子'],
  [/\bSummary\b/g, '摘要'],
  [/\bProduction\b/g, '正式'],
  [/\bTest\b/g, '測試'],
  [/\bcfg\b/g, '設定'],
  [/\brun\b/g, '執行'],
]
function formatRunCenterLabel(value: string, language: Language) {
  if (language !== 'zh-Hant') {
    return value.replace(/^Predictor Analysis\b/, 'Factor Analysis')
  }
  return zhLabelReplacements.reduce((label, [pattern, replacement]) => {
    return label.replace(pattern, replacement)
  }, value)
}

function formatBadge(value: string, language: Language) {
  return badgeLabel(value, language)
}

function formatModuleName(value: string, t: ReturnType<typeof useCopy>) {
  const normalized = value.toLowerCase()
  if (normalized === 'autorunner') return t('module.autorunner')
  if (normalized === 'wfa' || normalized === 'validation_workflow') return t('module.wfa')
  if (normalized === 'statanalyser') return t('module.statanalyser')
  return t('module.unknown')
}

function backtestConfigEmptyMessage(language: Language) {
  return language === 'zh-Hant'
    ? 'workspace/runs 目前沒有可執行策略 config。這是 fresh clone 的正常狀態；請指揮 agent 依內設 examples 建立 5 個 backtest config。'
    : 'No runnable strategy configs were found in workspace/runs. This is normal after a fresh clone; ask the project agent to initialize the built-in examples into 5 backtest configs.'
}

function wfaConfigEmptyMessage(language: Language) {
  return language === 'zh-Hant'
    ? 'workspace/wfa 目前沒有 WFA config。這是 fresh clone 的正常狀態；請指揮 agent 依內設 examples 建立 3 個 WFA config。'
    : 'No WFA configs were found in workspace/wfa. This is normal after a fresh clone; ask the project agent to initialize the built-in examples into 3 WFA configs.'
}

function formatJobStage(value: unknown, language: Language) {
  return jobLogLineLabel(value, language)
}

function readableStageName(stage: string, language: Language) {
  if (language !== 'zh-Hant') return stage.replace(/_/g, ' ')
  const names: Record<string, string> = {
    queued: '排隊',
    starting: '啟動',
    config_validation: '設定驗證',
    dataloader: '資料載入',
    backtester: '回測',
    valid: '結果核對',
    metricstracker: '績效指標',
    statanalyser: '統計分析',
    validation_workflow: 'WFA',
    app_export: '應用匯出',
    postprocessing: '結果整理',
    completed: '完成',
    failed: '失敗',
  }
  return names[stage] || stage.replace(/_/g, ' ')
}

function jobCountLabel(count: number, language: Language) {
  if (language === 'zh-Hant') return `${count} 個子任務`
  return `${count} ${count === 1 ? 'job' : 'jobs'}`
}

function subsetSizeLabel(jobCount: number, totalWeight: number, language: Language) {
  const size = jobCount >= 3 || totalWeight >= 4 ? 'large' : jobCount === 2 ? 'medium' : 'small'
  if (language === 'zh-Hant') {
    if (size === 'large') return '大型子集'
    if (size === 'medium') return '中型子集'
    return '小型子集'
  }
  if (size === 'large') return 'Large subset'
  if (size === 'medium') return 'Medium subset'
  return 'Small subset'
}

function batchSizeClass(jobCount: number, totalWeight: number) {
  if (jobCount >= 3 || totalWeight >= 4) return 'batch-card-large'
  if (jobCount === 2) return 'batch-card-medium'
  return 'batch-card-small'
}

function jobStatusClass(status: unknown) {
  const normalized = String(status || 'unknown').toLowerCase()
  if (normalized === 'completed') return 'job-row-completed'
  if (normalized === 'partial') return 'job-row-partial'
  if (normalized === 'failed') return 'job-row-failed'
  if (normalized === 'canceled') return 'job-row-canceled'
  if (normalized === 'canceling') return 'job-row-canceled'
  if (normalized === 'running') return 'job-row-running'
  if (normalized === 'queued' || normalized === 'pending') return 'job-row-queued'
  return 'job-row-neutral'
}

function isTerminalBatchStatus(status: unknown) {
  return ['completed', 'partial', 'failed', 'canceled'].includes(String(status || '').toLowerCase())
}

function mergeBatch(previous: any, incoming: any) {
  if (!previous) return incoming
  if (!incoming) return previous
  const oldTerminal = isTerminalBatchStatus(previous.status)
  const newTerminal = isTerminalBatchStatus(incoming.status)
  if (oldTerminal !== newTerminal) return newTerminal ? incoming : previous
  const oldTime = Date.parse(String(previous.updated_at || ''))
  const newTime = Date.parse(String(incoming.updated_at || ''))
  if (Number.isFinite(oldTime) && (!Number.isFinite(newTime) || newTime < oldTime)) return previous
  return JSON.stringify(previous) === JSON.stringify(incoming) ? previous : incoming
}

function isActiveBatchStatus(status: unknown) {
  return ['queued', 'running'].includes(String(status || '').toLowerCase())
}

function isTrackedBatchStatus(status: unknown) {
  return isActiveBatchStatus(status) || isTerminalBatchStatus(status)
}

function isCollapsedBatchStatus(status: unknown) {
  return String(status || '').toLowerCase() === 'canceled'
}

function isCancelRequested(job: Record<string, any>) {
  return Boolean(job?.cancel_requested) && String(job?.status || '').toLowerCase() === 'running'
}

function batchDisplayStatus(batch: Record<string, any>) {
  const jobs = Array.isArray(batch.jobs) ? batch.jobs : []
  return jobs.some((job: any) => isCancelRequested(job)) ? 'canceling' : String(batch.status || 'unknown')
}

function jobDisplayStatus(job: Record<string, any>) {
  return isCancelRequested(job) ? 'canceling' : String(job.status || 'unknown')
}

function batchProgress(batch: Record<string, any>) {
  const jobs = Array.isArray(batch.jobs) ? batch.jobs : []
  const total = jobs.length
  const done = jobs.filter((job: any) => isTerminalBatchStatus(job?.status)).length
  const running = jobs.filter((job: any) => String(job?.status || '').toLowerCase() === 'running').length
  const failed = jobs.filter((job: any) => String(job?.status || '').toLowerCase() === 'failed').length
  const percent = total > 0 ? Math.round((done / total) * 100) : 0
  const totalWeight = jobs.reduce((sum: number, job: any) => sum + Number(job?.weight || 1), 0)
  return { total, done, running, failed, percent, totalWeight }
}

function isBatchCancelable(batch: Record<string, any>) {
  if (!isActiveBatchStatus(batch.status)) return false
  const jobs = Array.isArray(batch.jobs) ? batch.jobs : []
  return jobs.some((job: any) => isActiveBatchStatus(job?.status) && !isCancelRequested(job))
}

function schedulerHint(progress: ReturnType<typeof batchProgress>, language: Language) {
  if (progress.total > 1) {
    return language === 'zh-Hant'
      ? '排程：工作會按提交次序逐一執行；目前工作完成後，下一份才會開始。'
      : 'Scheduler: jobs run one at a time in submission order; the next job waits for the current job to finish.'
  }
  return null
}

function parseTimeMs(value: unknown) {
  const parsed = Date.parse(String(value || ''))
  return Number.isFinite(parsed) ? parsed : null
}

function formatDuration(ms: number, language: Language) {
  const safeMs = Math.max(0, Math.floor(ms))
  const totalSeconds = Math.floor(safeMs / 1000)
  const hours = Math.floor(totalSeconds / 3600)
  const minutes = Math.floor((totalSeconds % 3600) / 60)
  const seconds = totalSeconds % 60
  if (hours > 0) return language === 'zh-Hant' ? `${hours}小時 ${minutes}分` : `${hours}h ${minutes}m`
  if (minutes > 0) return language === 'zh-Hant' ? `${minutes}分 ${seconds}秒` : `${minutes}m ${seconds}s`
  return language === 'zh-Hant' ? `${seconds}秒` : `${seconds}s`
}

function formatAge(timeMs: number | null, nowMs: number, language: Language) {
  if (timeMs === null) return language === 'zh-Hant' ? '未有更新時間' : 'no update time'
  const label = formatDuration(nowMs - timeMs, language)
  return language === 'zh-Hant' ? `${label}前更新` : `updated ${label} ago`
}

function stageOrderForModule(module: unknown) {
  const normalized = String(module || '').toLowerCase()
  if (normalized === 'wfa' || normalized === 'validation_workflow') {
    return ['queued', 'starting', 'config_validation', 'validation_workflow', 'app_export', 'postprocessing', 'completed']
  }
  return [
    'queued',
    'starting',
    'config_validation',
    'dataloader',
    'backtester',
    'valid',
    'metricstracker',
    'statanalyser',
    'app_export',
    'postprocessing',
    'completed',
  ]
}

function stageProgress(job: Record<string, any>) {
  const order = stageOrderForModule(job.module)
  const status = String(job.status || '').toLowerCase()
  if (isTerminalBatchStatus(status)) {
    return { index: order.length, total: order.length, percent: 100 }
  }
  const stage = String(job.stage || 'queued').toLowerCase()
  const rawIndex = order.indexOf(stage)
  const index = rawIndex >= 0 ? rawIndex + 1 : 1
  return {
    index,
    total: order.length,
    percent: Math.max(4, Math.round((index / order.length) * 100)),
  }
}

function jobTiming(job: Record<string, any>, nowMs: number, language: Language) {
  const status = String(jobDisplayStatus(job) || '').toLowerCase()
  const createdAt = parseTimeMs(job.created_at)
  const startedAt = parseTimeMs(job.started_at)
  const updatedAt = parseTimeMs(job.updated_at || job.started_at || job.created_at)
  const completedAt = parseTimeMs(job.completed_at)
  const cancelRequested = isCancelRequested(job)
  const elapsedEnd = completedAt ?? (cancelRequested ? (updatedAt ?? nowMs) : nowMs)
  const elapsed =
    startedAt === null
      ? createdAt === null
        ? '-'
        : language === 'zh-Hant'
          ? `等候 ${formatDuration(elapsedEnd - createdAt, language)}`
          : `queued ${formatDuration(elapsedEnd - createdAt, language)}`
      : formatDuration(elapsedEnd - startedAt, language)
  const ageMs = updatedAt === null ? 0 : nowMs - updatedAt
  const stale = status === 'running' && ageMs > 180000
  const healthyLongRunning = status === 'running' && !stale && startedAt !== null && (elapsedEnd - startedAt) >= 180000
  return {
    elapsed,
    updated: cancelRequested
      ? language === 'zh-Hant'
        ? '已要求停止'
        : 'stop requested'
      : formatAge(updatedAt, nowMs, language),
    stale,
    healthyLongRunning,
  }
}

function jobStatusMessage(job: Record<string, any>, language: Language) {
  const durationText = jobDurationBreakdown(job, language)
  const error = String(job.error || '').trim()
  if (error) {
    return {
      kind: 'error',
      text: language === 'zh-Hant'
        ? `錯誤：${error}${durationText ? ` · ${durationText}` : ''}`
        : `Error: ${error}${durationText ? ` · ${durationText}` : ''}`,
    }
  }
  const stageMessage = String(job.stage_message || '').trim()
  if (stageMessage) {
    return {
      kind: 'stage',
      text: `${formatJobStage(stageMessage, language)}${durationText ? ` · ${durationText}` : ''}`,
    }
  }
  const logs = Array.isArray(job.logs) ? job.logs : []
  const lastLog = String(logs[logs.length - 1] || '').trim()
  if (!lastLog) return null
  return {
    kind: 'stage',
    text: `${formatJobStage(lastLog, language)}${durationText ? ` · ${durationText}` : ''}`,
  }
}

function jobDurationBreakdown(job: Record<string, any>, language: Language) {
  const durations = job.stage_durations
  if (!durations || typeof durations !== 'object') return ''
  const order = stageOrderForModule(job.module).filter((stage) => stage !== 'queued' && stage !== 'completed')
  const parts = order
    .map((stage) => {
      const seconds = Number(durations[stage] || 0)
      if (!Number.isFinite(seconds) || seconds <= 0) return null
      return `${readableStageName(stage, language)} ${formatDuration(seconds * 1000, language)}`
    })
    .filter((part): part is string => Boolean(part))
  if (parts.length === 0) return ''
  return language === 'zh-Hant' ? `各段耗時：${parts.join(' / ')}` : `stage time: ${parts.join(' / ')}`
}

function debugErrorPayload(error: unknown) {
  if (error instanceof AppApiError) {
    return {
      name: error.name,
      message: error.message,
      status: error.status,
      path: error.path,
      detail: error.detail,
    }
  }
  if (error instanceof Error) {
    return {
      name: error.name,
      message: error.message,
      stack: error.stack,
    }
  }
  return { value: String(error ?? '') }
}

function batchDebugPayload(batch: Record<string, any>) {
  return {
    batch_id: batch.batch_id,
    module: batch.module,
    status: batch.status,
    jobs: (Array.isArray(batch.jobs) ? batch.jobs : []).map((job: any) => ({
      job_id: job.job_id,
      module: job.module,
      label: job.label,
      display_label: job.display_label,
      config_path: job.config_path,
      status: job.status,
      stage: job.stage,
      stage_message: job.stage_message,
      progress: job.progress,
      error: job.error,
      failure: job.failure,
      run_id: job.run_id,
      result_refs: job.result_refs,
      created_at: job.created_at,
      started_at: job.started_at,
      updated_at: job.updated_at,
      completed_at: job.completed_at,
      logs: job.logs,
    })),
  }
}

function configLabelParts(label: string) {
  const match = label.match(/^(\d{4}-\d{2}-\d{2})\s*[|｜]\s*(.+?)\s*[|｜]\s*(#[a-fA-F0-9]+)$/)
  return match ? { main: match[2], detail: `${match[1]} · ${match[3]}` } : { main: label, detail: '' }
}

function ConfigSelector({
  title,
  items,
  selected,
  onChange,
  t,
  formatLabel = (value: string) => value,
  formatBadge = (value: string) => value,
  disabled = false,
  disabledMessage,
  emptyMessage,
  noMatchingMessage,
  workspaceTarget,
  outputTarget,
  folderBusy = false,
  onOpenFolder,
  onSubmit,
  submitLabel,
  selectedLabel,
  language,
  submitting = false,
}: {
  title: string
  items: ConfigItem[]
  selected: string[]
  onChange: (value: string[]) => void
  t: ReturnType<typeof useCopy>
  formatLabel?: (value: string) => string
  formatBadge?: (value: string) => string
  disabled?: boolean
  disabledMessage?: string
  emptyMessage?: string
  noMatchingMessage?: string
  workspaceTarget?: string
  outputTarget?: string
  folderBusy?: boolean
  onOpenFolder?: (target: string) => void
  onSubmit?: () => void
  submitLabel?: string
  selectedLabel?: string
  language: Language
  submitting?: boolean
}) {
  const [search, setSearch] = useState('')
  const [filter, setFilter] = useState<'all' | 'builtin' | 'custom' | 'selected'>(() => items.some((item) => item.catalog_kind === 'builtin') ? 'builtin' : 'all')
  const safeItems = useMemo(
    () => (Array.isArray(items) ? [...items].sort(compareConfigNewestFirst) : []),
    [items],
  )
  const filtered = useMemo(
    () => safeItems.filter((item) => {
      if (filter === 'selected') return selected.includes(item.value)
      const kind = item.catalog_kind === 'builtin' ? 'builtin' : 'custom'
      return (filter === 'all' || filter === kind) && String(item.display_label || item.filename || item.label || '').toLowerCase().includes(search.trim().toLowerCase())
    }),
    [safeItems, search, filter, selected],
  )
  return (
    <div className={`selector-card${disabled ? ' selector-card-disabled' : ''}`}>
      <div className="selector-header" style={{ flexWrap: 'wrap' }}>
        <div className="selector-title" style={{ whiteSpace: 'nowrap', flexShrink: 0 }}>{title}</div>
        {onOpenFolder && (workspaceTarget || outputTarget) ? (
          <div className="selector-header-actions">
            {workspaceTarget ? (
              <button
                type="button"
                className="ghost-button selector-open-folder-button"
                disabled={folderBusy}
                onClick={() => onOpenFolder(workspaceTarget)}
              >
                {t('runCenter.openWorkspace')}
              </button>
            ) : null}
            {outputTarget ? (
              <button
                type="button"
                className="ghost-button selector-open-folder-button"
                disabled={folderBusy}
                onClick={() => onOpenFolder(outputTarget)}
              >
                {t('runCenter.openOutput')}
              </button>
            ) : null}
          </div>
        ) : null}
      </div>
      {disabledMessage ? <div className="selector-disabled-note">{disabledMessage}</div> : null}
      <div className="selector-actions" role="group" aria-label={language === 'zh-Hant' ? '設定分類' : 'Config category'}>
        {(['all', 'builtin', 'custom', 'selected'] as const).map((kind) => {
          if (kind === 'selected' && !onSubmit) return null
          const active = filter === kind
          const label = kind === 'selected' ? `${selectedLabel} ${selected.length}` : language === 'zh-Hant'
            ? ({all: '全部設定', builtin: '內置', custom: '自訂'}[kind])
            : ({all: 'All configs', builtin: 'Built-in', custom: 'Custom'}[kind])
          return <button type="button" key={kind} aria-pressed={active} onClick={() => setFilter(kind)}
            style={{ border: 0, borderBottom: active ? '2px solid var(--accent-gold)' : '2px solid transparent', background: 'transparent', color: active ? 'var(--accent-gold)' : 'var(--text-dim)', padding: '8px 2px', cursor: 'pointer', font: 'inherit', fontWeight: active ? 700 : 400 }}>{label}</button>
        })}
      </div>
      <div className="selector-toolbar selector-actions">
        <input
          className="text-input"
          placeholder={t('runCenter.searchConfig')}
          value={search}
          disabled={disabled}
          onChange={(event) => setSearch(event.target.value)}
        />
        <div className="selector-actions" role="group" aria-label={language === 'zh-Hant' ? '選取操作' : 'Selection actions'}>
          <button type="button" className="ghost-button" style={{ borderRadius: 6, background: 'rgba(var(--brand-champagne-rgb), .18)' }}
            disabled={disabled} onClick={() => onChange(Array.from(new Set([...selected, ...filtered.map((item) => item.value)])))}>
            {language === 'zh-Hant' ? '全選目前清單' : 'Select visible'}
          </button>
          <button type="button" disabled={disabled} aria-label={language === 'zh-Hant' ? '清除此模組全部已選' : 'Clear all selections in this module'} onClick={() => onChange([])}
            style={{ border: 0, background: 'transparent', color: 'var(--text-dim)', padding: '10px 4px', cursor: 'pointer', font: 'inherit' }}>
            {language === 'zh-Hant' ? '清除選取' : 'Clear selection'}
          </button>
        </div>
      </div>
      <div className="checkbox-list">
        {filtered.length === 0 ? (
          <div className="selector-empty-state">
            {safeItems.length > 0
              ? noMatchingMessage || 'No matching configs.'
              : emptyMessage || 'No configs found.'}
          </div>
        ) : null}
        {filtered.map((item) => {
          const original = String(item.display_label || item.filename || item.label || '')
          const parts = configLabelParts(original)
          return (
            <label key={item.value} className="checkbox-row" title={`${original} · ${item.value}`}>
              <input
                type="checkbox"
                aria-label={original}
                checked={selected.includes(item.value)}
                disabled={disabled}
                onChange={(event) =>
                  onChange(event.target.checked ? [...selected, item.value] : selected.filter((value) => value !== item.value))
                }
              />
              <span className="checkbox-label-block">
                <span className="checkbox-label-main">
                  {formatLabel(parts.main)}
                  {(item.badges || []).map((badge) => (
                    <span key={`${item.value}-${badge}`} className="mini-badge">{formatBadge(badge)}</span>
                  ))}
                </span>
                {parts.detail ? <span className="checkbox-label-subtle">{parts.detail}</span> : null}
              </span>
            </label>
          )
        })}
      </div>
      {onSubmit ? (
        <div className="selector-footer selector-header run-module-tabs">
          <button
            type="button"
            className="run-submit-button"
            disabled={submitting || selected.length === 0}
            onClick={onSubmit}
          >
            {submitLabel}
          </button>
        </div>
      ) : null}
    </div>
  )
}

export function RunCenterPage() {
  const queryClient = useQueryClient()
  const addBatchId = useAppStore((state) => state.addBatchId)
  const removeBatchId = useAppStore((state) => state.removeBatchId)
  const replaceBatchIds = useAppStore((state) => state.replaceBatchIds)
  const serverSessionId = useAppStore((state) => state.serverSessionId)
  const setServerSessionId = useAppStore((state) => state.setServerSessionId)
  const setSelectedMetricsRunId = useAppStore((state) => state.setSelectedMetricsRunId)
  const setSelectedWfaRunId = useAppStore((state) => state.setSelectedWfaRunId)
  const trackedBatchIds = useAppStore((state) => state.batchIds)
  const language = useAppStore((state) => state.language)
  const t = useCopy(language)
  const [selectedAutorunner, setSelectedAutorunner] = useState<string[]>([])
  const [selectedWfa, setSelectedWfa] = useState<string[]>([])
  const [activeModule, setActiveModule] = useState<'autorunner' | 'wfa'>('autorunner')
  const [liveBatches, setLiveBatches] = useState<Record<string, any>>({})
  const liveBatchesRef = useRef(liveBatches)
  liveBatchesRef.current = liveBatches
  const [staleBatchIds, setStaleBatchIds] = useState<string[]>([])
  const pendingBatchReads = useRef<Partial<Record<string, Promise<void>>>>({})
  const sessionGeneration = useRef(0)
  const mergeLiveBatch = useCallback((batch: any) => {
    const id = String(batch?.batch_id || '')
    if (!id) return
    setLiveBatches(current => {
      const merged = mergeBatch(current[id], batch)
      return merged === current[id] ? current : { ...current, [id]: merged }
    })
  }, [])
  const [nowMs, setNowMs] = useState(() => Date.now())
  const [runCenterFeedback, setRunCenterFeedback] = useState('')
  const [lastDebugError, setLastDebugError] = useState<Record<string, unknown> | null>(null)
  const [pendingStopBatchId, setPendingStopBatchId] = useState<string | null>(null)
  const socketsRef = useRef<Record<string, { dispose: () => void }>>({})
  const trackedBatchIdsRef = useRef(trackedBatchIds)
  trackedBatchIdsRef.current = trackedBatchIds
  const syncedCompletedRunIdsRef = useRef<Set<string>>(new Set())

  const configsQuery = useQuery({
    queryKey: ['run-center-configs'],
    queryFn: api.runCenterConfigs,
    staleTime: 15000,
  })
  const commandCenterQuery = useQuery({
    queryKey: ['live-status'],
    queryFn: api.liveStatus,
    staleTime: 1000,
    refetchInterval: 1500,
  })
  const batchMutation = useMutation({
    mutationFn: (payload: { module: string; config_paths: string[] }) =>
      api.createBatch(payload),
    onSuccess: (data) => {
      addBatchId(data.batch_id)
      mergeLiveBatch(data)
      setRunCenterFeedback('')
      setLastDebugError(null)
      queryClient.invalidateQueries({ queryKey: ['command-center'] })
      queryClient.invalidateQueries({ queryKey: ['live-status'] })
    },
    onError: (error: unknown) => {
      console.debug('[RunCenter] run_center_batch_submit_failed', error)
      setRunCenterFeedback(operationErrorLabel('run_center_batch_submit_failed', language))
      setLastDebugError({
        operation: 'run_center_batch_submit_failed',
        timestamp: new Date().toISOString(),
        error: debugErrorPayload(error),
      })
    },
  })
  const cancelBatchMutation = useMutation({
    mutationFn: (batchId: string) => api.cancelBatch(batchId),
    onSuccess: (data) => {
      setPendingStopBatchId(null)
      mergeLiveBatch(data)
      if (isTerminalBatchStatus(data?.status)) {
        removeBatchId(String(data.batch_id))
      }
      setRunCenterFeedback(
        language === 'zh-Hant'
          ? `已送出停止要求：${data.batch_id}`
          : `Stop requested: ${data.batch_id}`,
      )
      setLastDebugError(null)
      queryClient.invalidateQueries({ queryKey: ['command-center'] })
      queryClient.invalidateQueries({ queryKey: ['live-status'] })
    },
    onError: (error: unknown) => {
      console.debug('[RunCenter] run_center_batch_cancel_failed', error)
      setRunCenterFeedback(
        language === 'zh-Hant'
          ? '停止工作失敗，請打開 DEBUG 面板查看錯誤。'
          : 'Unable to stop the batch. Open the debug panel for details.',
      )
      setLastDebugError({
        operation: 'run_center_batch_cancel_failed',
        timestamp: new Date().toISOString(),
        error: debugErrorPayload(error),
      })
    },
  })
  const folderMutation = useMutation({
    mutationFn: (target: string) => api.openFolder({ target }),
    onSuccess: (data) => {
      const openedPath = String(data?.path || '')
      setRunCenterFeedback(
        language === 'zh-Hant'
          ? `已開啟資料夾：${openedPath}`
          : `Opened folder: ${openedPath}`,
      )
      setLastDebugError(null)
    },
    onError: (error: unknown) => {
      console.debug('[RunCenter] workspace_open_failed', error)
      setRunCenterFeedback(
        language === 'zh-Hant'
          ? '無法開啟資料夾。'
          : 'Unable to open the folder.',
      )
      setLastDebugError({
        operation: 'workspace_open_failed',
        timestamp: new Date().toISOString(),
        error: debugErrorPayload(error),
      })
    },
  })

  const sameIds = (left: string[], right: string[]) =>
    left.length === right.length && left.every((value, index) => value === right[index])

  const syncCompletedBatchResults = useCallback((batch: Record<string, any>) => {
    const jobs = Array.isArray(batch?.jobs) ? batch.jobs : []
    const completedJobs = jobs
      .filter((job: any) => String(job?.status || '') === 'completed' && String(job?.run_id || ''))
      .filter((job: any) => !syncedCompletedRunIdsRef.current.has(String(job.run_id)))

    if (completedJobs.length === 0) {
      return
    }

    completedJobs.forEach((job: any) => syncedCompletedRunIdsRef.current.add(String(job.run_id)))
    const autorunnerJobs = completedJobs.filter((job: any) => String(job?.module || '') === 'autorunner')
    const wfaJobs = completedJobs.filter((job: any) =>
      ['wfa', 'validation_workflow'].includes(String(job?.module || '')),
    )

    if (autorunnerJobs.length > 0) {
      const latestAutorunnerRunId = String(autorunnerJobs[autorunnerJobs.length - 1]?.run_id || '')
      if (latestAutorunnerRunId) {
        setSelectedMetricsRunId(latestAutorunnerRunId)
      }
      queryClient.invalidateQueries({ queryKey: ['metrics-runs'] })
      queryClient.invalidateQueries({ queryKey: ['command-center'] })
      queryClient.invalidateQueries({ queryKey: ['live-status'] })
    }

    if (wfaJobs.length > 0) {
      const latestWfaRunId = String(wfaJobs[wfaJobs.length - 1]?.run_id || '')
      if (latestWfaRunId) {
        setSelectedWfaRunId(latestWfaRunId)
      }
      queryClient.invalidateQueries({ queryKey: ['wfa-runs'] })
      queryClient.invalidateQueries({ queryKey: ['command-center'] })
      queryClient.invalidateQueries({ queryKey: ['live-status'] })
    }
  }, [queryClient, setSelectedMetricsRunId, setSelectedWfaRunId])

  useEffect(() => {
    const timer = window.setInterval(() => setNowMs(Date.now()), 1000)
    return () => window.clearInterval(timer)
  }, [])

  useEffect(() => {
    if (!pendingStopBatchId) return undefined
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape' && !cancelBatchMutation.isPending) {
        setPendingStopBatchId(null)
      }
    }
    window.addEventListener('keydown', onKeyDown)
    return () => window.removeEventListener('keydown', onKeyDown)
  }, [cancelBatchMutation.isPending, pendingStopBatchId])

  const refreshBatch = useCallback((batchId: string) => {
    if (pendingBatchReads.current[batchId]) return pendingBatchReads.current[batchId]
    const generation = sessionGeneration.current
    const request: Promise<void> = api.getBatch(batchId).then((batch) => {
      if (generation !== sessionGeneration.current) return
      mergeLiveBatch(batch)
      setStaleBatchIds(current => current.filter(id => id !== batchId))
      syncCompletedBatchResults(batch)
    }).catch((error) => {
      if (generation !== sessionGeneration.current) return
      if (error instanceof AppApiError && error.status === 404) {
        removeBatchId(batchId)
        setLiveBatches(current => {
          if (!current[batchId]) return current
          const next = { ...current }; delete next[batchId]; return next
        })
        setStaleBatchIds(current => current.filter(id => id !== batchId))
      } else {
        setStaleBatchIds(current => current.includes(batchId) ? current : [...current, batchId])
      }
    }).finally(() => { if (pendingBatchReads.current[batchId] === request) delete pendingBatchReads.current[batchId] })
    pendingBatchReads.current[batchId] = request
    return request
  }, [mergeLiveBatch, removeBatchId, syncCompletedBatchResults])

  useEffect(() => {
    if (!commandCenterQuery.data) return
    const active = Array.isArray(commandCenterQuery.data.active_batches) ? commandCenterQuery.data.active_batches : []
    const activeIds = active.map((batch: any) => String(batch?.batch_id || '')).filter(Boolean)
    const nextSession = String(commandCenterQuery.data.server_session_id || '')
    if (nextSession && serverSessionId && nextSession !== serverSessionId) {
      sessionGeneration.current += 1
      pendingBatchReads.current = {}
      setStaleBatchIds([])
      setServerSessionId(nextSession)
      setLiveBatches(Object.fromEntries(active.map((batch: any) => [String(batch?.batch_id || ''), batch]).filter((entry: any) => entry[0])))
      replaceBatchIds(activeIds)
      Object.values(socketsRef.current).forEach(subscription => subscription.dispose())
      socketsRef.current = {}
      return
    }
    if (nextSession && !serverSessionId) setServerSessionId(nextSession)
    active.forEach((batch: any) => mergeLiveBatch(batch))
    const nextIds = Array.from(new Set<string>([...activeIds, ...trackedBatchIds])).slice(0, 8)
    if (!sameIds(trackedBatchIds, nextIds)) replaceBatchIds(nextIds)
  }, [commandCenterQuery.data, mergeLiveBatch, replaceBatchIds, serverSessionId, setServerSessionId, trackedBatchIds])

  useEffect(() => {
    let disposed = false
    const refresh = () => {
      if (disposed) return
      trackedBatchIds.forEach(id => {
        if (!isTerminalBatchStatus(liveBatchesRef.current[id]?.status)) void refreshBatch(id)
      })
    }
    refresh()
    const timer = window.setInterval(refresh, 1500)
    return () => { disposed = true; window.clearInterval(timer) }
  }, [trackedBatchIds, refreshBatch])

  useEffect(() => {
    const trackedSet = new Set(trackedBatchIds)
    Object.entries(socketsRef.current).forEach(([id, subscription]) => {
      if (!trackedSet.has(id)) { subscription.dispose(); delete socketsRef.current[id] }
    })
    trackedBatchIds.forEach(id => {
      if (socketsRef.current[id] || isTerminalBatchStatus(liveBatchesRef.current[id]?.status)) return
      socketsRef.current[id] = subscribeBatchSocket({
        create: () => createBatchSocket(id),
        refresh: () => { void refreshBatch(id) },
        shouldReconnect: () => trackedBatchIdsRef.current.includes(id) && !isTerminalBatchStatus(liveBatchesRef.current[id]?.status),
      })
    })
  }, [trackedBatchIds, refreshBatch, serverSessionId])

  useEffect(() => {
    Object.entries(socketsRef.current).forEach(([id, subscription]) => {
      if (isTerminalBatchStatus(liveBatches[id]?.status)) {
        subscription.dispose()
        delete socketsRef.current[id]
      }
    })
  }, [liveBatches])

  useEffect(() => () => {
    sessionGeneration.current += 1
    Object.values(socketsRef.current).forEach(subscription => subscription.dispose())
    socketsRef.current = {}
  }, [])

  if (configsQuery.isLoading) {
    return <div className="page-loading">{t('common.loading.runCenter')}</div>
  }
  if (configsQuery.error || !configsQuery.data) {
    return <div className="page-error">{t('runCenter.unableConfigs')}</div>
  }
  const autorunnerItems = Array.isArray(configsQuery.data.autorunner) ? configsQuery.data.autorunner : []
  const wfaItems = Array.isArray(configsQuery.data.wfa) ? configsQuery.data.wfa : []
  const formatDisplayLabel = (value: string) => formatRunCenterLabel(value, language)

  const submitBatch = (module: string, configPaths: string[]) => {
    if (configPaths.length === 0) {
      return
    }
    batchMutation.mutate({ module, config_paths: configPaths })
  }
  const openFolder = (target: string) => {
    folderMutation.mutate(target)
  }
  const requestStopBatch = (batchId: string) => {
    setPendingStopBatchId(batchId)
  }
  const closeStopDialog = () => {
    if (!cancelBatchMutation.isPending) {
      setPendingStopBatchId(null)
    }
  }
  const confirmStopBatch = () => {
    if (!pendingStopBatchId) return
    cancelBatchMutation.mutate(pendingStopBatchId)
  }

  const activeBatches = Array.isArray(commandCenterQuery.data?.active_batches)
    ? commandCenterQuery.data.active_batches
    : []
  const mergedBatches: Record<string, any> = { ...liveBatches }
  activeBatches.forEach((batch: any) => {
    const id = String(batch?.batch_id || '')
    if (id) mergedBatches[id] = mergeBatch(mergedBatches[id], batch)
  })
  const renderedIds = Array.from(new Set<string>([
    ...activeBatches.map((batch: any) => String(batch?.batch_id || '')).filter(Boolean),
    ...trackedBatchIds.slice(0, 8),
  ]))
  const renderedBatches = renderedIds.map(id => mergedBatches[id]).filter(Boolean)
  const safeBatches = renderedBatches
    .filter((batch): batch is Record<string, any> => Boolean(batch) && typeof batch === 'object')
    .map((batch) => ({
      ...batch,
      batch_id: String(batch?.batch_id || 'unknown-batch'),
      module: String(batch?.module || 'unknown'),
      status: String(batch?.status || 'unknown'),
      jobs: Array.isArray(batch?.jobs) ? batch.jobs : [],
    }))
  const batchResultJobs = safeBatches.flatMap((batch) =>
    batch.jobs
      .filter((job: any) => ['completed', 'partial'].includes(String(job?.status || '').toLowerCase()) && job?.run_id)
      .map((job: any) => ({ ...job, batch_id: batch.batch_id })),
  )

  return (
    <div className="page-stack metrics-cosmos run-center-page">
      <SectionCard
        title={t('runCenter.title')}
      >
        <div className="run-module-bar selector-header">
          <div className="run-module-tabs selector-actions" aria-label={language === 'zh-Hant' ? '執行模組' : 'Run module'}>
            <button
              type="button"
              className="ghost-button"
              aria-pressed={activeModule === 'autorunner'}
              onClick={() => setActiveModule('autorunner')}
            >
              {t('workflow.backtests')} · {selectedAutorunner.length}
            </button>
            <button
              type="button"
              className="ghost-button"
              aria-pressed={activeModule === 'wfa'}
              onClick={() => setActiveModule('wfa')}
            >
              {t('workflow.walkForward')} · {selectedWfa.length}
            </button>
          </div>
          <span className="run-module-unavailable">{t('workflow.factorAnalysis')} · {language === 'zh-Hant' ? '暫未開放' : 'Unavailable'}</span>
        </div>
        <div hidden={activeModule !== 'autorunner'}>
          <ConfigSelector
            title={t('workflow.backtests')}
            items={autorunnerItems}
            selected={selectedAutorunner}
            onChange={setSelectedAutorunner}
            onSubmit={() => submitBatch('autorunner', selectedAutorunner)}
            submitLabel={t('runCenter.runBacktestBatch')}
            language={language}
            selectedLabel={language === 'zh-Hant' ? '已選' : 'Selected'}
            submitting={batchMutation.isPending}
            t={t}
            formatLabel={formatDisplayLabel}
            formatBadge={(value) => formatBadge(value, language)}
            workspaceTarget="autorunner"
            outputTarget="autorunner-output"
            folderBusy={folderMutation.isPending}
            onOpenFolder={openFolder}
            emptyMessage={backtestConfigEmptyMessage(language)}
            noMatchingMessage={language === 'zh-Hant' ? '沒有符合搜尋的回測 config。' : 'No matching backtest configs.'}
          />
          <StrategyConfigEditor selectedPath={selectedAutorunner.length === 1 ? selectedAutorunner[0] : null}
            language={language} onSaved={() => { void queryClient.invalidateQueries({ queryKey: ['run-center-configs'] }) }} />
        </div>
        <div hidden={activeModule !== 'wfa'}>
          <ConfigSelector
            title={t('workflow.walkForward')}
            items={wfaItems}
            selected={selectedWfa}
            onChange={setSelectedWfa}
            onSubmit={() => submitBatch('wfa', selectedWfa)}
            submitLabel={t('runCenter.runWfaBatch')}
            language={language}
            selectedLabel={language === 'zh-Hant' ? '已選' : 'Selected'}
            submitting={batchMutation.isPending}
            t={t}
            formatLabel={formatDisplayLabel}
            formatBadge={(value) => formatBadge(value, language)}
            workspaceTarget="wfa"
            outputTarget="wfa-output"
            folderBusy={folderMutation.isPending}
            onOpenFolder={openFolder}
            emptyMessage={wfaConfigEmptyMessage(language)}
            noMatchingMessage={language === 'zh-Hant' ? '沒有符合搜尋的 WFA config。' : 'No matching WFA configs.'}
          />
        </div>
        {runCenterFeedback ? (
          <div className="research-feedback-banner" style={{ marginTop: '1rem' }}>
            {runCenterFeedback}
          </div>
        ) : null}
      </SectionCard>

      <div id="run-center-debug-panel">
          <details className="diagnostic-details">
            <summary>
              {language === 'zh-Hant'
                ? `執行詳情 · ${safeBatches.length} 個批次`
                : `Run details · ${safeBatches.length} ${safeBatches.length === 1 ? 'batch' : 'batches'}`}
            </summary>
            <pre className="log-view">
              {JSON.stringify(
                {
                  last_error: lastDebugError,
                  batches: safeBatches.map(batchDebugPayload),
                },
                null,
                2,
              )}
            </pre>
          </details>
      </div>

      <SectionCard title={t('runCenter.runningJobs')}>
        {safeBatches.length === 0 ? (
          <div className="muted">{t('runCenter.noTrackedBatches')}</div>
        ) : (
          <div className="batch-list">
            {safeBatches.map((batch) => {
              const progress = batchProgress(batch)
              const cancelable = isBatchCancelable(batch)
              const displayStatus = batchDisplayStatus(batch)
              const collapsed = isCollapsedBatchStatus(displayStatus)
              const schedulingNote = schedulerHint(progress, language)
              return (
              <div
                key={batch.batch_id}
                className={`batch-card ${batchSizeClass(progress.total, progress.totalWeight)} batch-card-${batch.module}${collapsed ? ' batch-card-canceled batch-card-collapsed' : ''}`}
              >
                <div className="batch-card-header">
                  <div className="batch-heading">
                    <div className="batch-title-row">
                      <div className="run-card-title">{batch.batch_id}</div>
                      {!collapsed ? (
                        <span className="subset-pill">
                          {subsetSizeLabel(progress.total, progress.totalWeight, language)}
                        </span>
                      ) : null}
                      {!collapsed ? <span className="subset-count-pill">{jobCountLabel(progress.total, language)}</span> : null}
                    </div>
                    {!collapsed ? <div className="run-card-subtitle">{formatModuleName(batch.module, t)}</div> : null}
                  </div>
                  <div className="batch-card-status-actions">
                    <StatusBadge status={displayStatus} />
                    {staleBatchIds.includes(batch.batch_id) ? <span>{language === 'zh-Hant' ? '暫時未能更新進度，正在重試' : 'Unable to refresh progress; retrying'}</span> : null}
                    {cancelable ? (
                      <button
                        type="button"
                        className="batch-stop-button"
                        onClick={() => requestStopBatch(batch.batch_id)}
                        disabled={cancelBatchMutation.isPending}
                      >
                        {language === 'zh-Hant' ? '停止' : 'Stop'}
                      </button>
                    ) : null}
                  </div>
                </div>
                {!collapsed ? (
                  <>
                <div className="batch-progress-shell" aria-label={`${progress.percent}%`}>
                  <div className="batch-progress-track">
                    <div className="batch-progress-fill" style={{ width: `${progress.percent}%` }} />
                  </div>
                  <div className="batch-progress-meta">
                    <span>
                      {language === 'zh-Hant'
                        ? `完成 ${progress.done}/${progress.total}`
                        : `${progress.done}/${progress.total} done`}
                    </span>
                    <span>
                      {language === 'zh-Hant'
                        ? `執行中 ${progress.running} · 失敗 ${progress.failed}`
                        : `${progress.running} running · ${progress.failed} failed`}
                    </span>
                  </div>
                </div>
                {schedulingNote ? (
                  <div className="batch-scheduler-hint">{schedulingNote}</div>
                ) : null}
                <div className="job-list">
                  {batch.jobs.map((job: any) => {
                    const stage = stageProgress(job)
                    const timing = jobTiming(job, nowMs, language)
                    const statusMessage = jobStatusMessage(job, language)
                    const displayJobStatus = jobDisplayStatus(job)
                    const structuredProgress = formatStructuredProgressLabel(job.progress, language)
                    return (
                    <div key={job.job_id} className={`job-row ${jobStatusClass(displayJobStatus)}`}>
                      <span className="job-rail-marker" aria-hidden="true" />
                      <div className="job-main">
                        <div className="job-title-line">
                          <span>
                            {formatDisplayLabel(String(job.display_label || job.label || ''))}
                          </span>
                          {(job.label_badges || []).map((badge: string) => (
                            <span key={`${job.job_id}-${badge}`} className="mini-badge">
                              {formatBadge(badge, language)}
                            </span>
                          ))}
                        </div>
                        <div className="job-stage-line">
                          <span>{formatJobStage(job.stage, language)}</span>
                          <span>
                            {language === 'zh-Hant'
                              ? `流程 ${stage.index}/${stage.total}`
                              : `pipeline ${stage.index}/${stage.total}`}
                          </span>
                        </div>
                        {statusMessage ? (
                          <div className={`job-status-message job-status-message-${statusMessage.kind}`}>
                            {statusMessage.text}
                          </div>
                        ) : null}
                        {structuredProgress ? (
                          <div className="job-progress-detail">
                            {structuredProgress}
                          </div>
                        ) : null}
                        <div className="job-stage-meter" aria-label={`${stage.percent}%`}>
                          <div className="job-stage-meter-fill" style={{ width: `${stage.percent}%` }} />
                        </div>
                        <div className={`job-timing${timing.stale ? ' job-timing-stale' : ''}`}>
                          <span>
                            {language === 'zh-Hant' ? `已用時 ${timing.elapsed}` : `elapsed ${timing.elapsed}`}
                          </span>
                          {timing.stale ? (
                            <span>{language === 'zh-Hant' ? '超過 3 分鐘無更新，可能卡住或仍在長算' : 'no update for 3m; may be stuck or still computing'}</span>
                          ) : null}
                          {timing.healthyLongRunning ? (
                            <span className="job-timing-healthy">
                              {language === 'zh-Hant' ? '運行較久但仍正常：最近有進度或 heartbeat' : 'running longer than estimated but healthy: recent progress or heartbeat'}
                            </span>
                          ) : null}
                        </div>
                        <pre className="log-view job-log-view">
                          {selectJobLogEntries(job, 8)
                            .map((line: unknown) => formatRunLogLine(
                              line,
                              language,
                              undefined,
                              formatJobStage,
                            ))
                            .join('\n') || t('runCenter.noLogsYet')}
                        </pre>
                      </div>
                      <StatusBadge status={displayJobStatus} />
                    </div>
                    )
                  })}
                </div>
                  </>
                ) : null}
              </div>
              )
            })}
          </div>
        )}
      </SectionCard>

      <SectionCard title={t('runCenter.batchResults')}>
        <div className="run-card-list">
          {batchResultJobs.length === 0 ? (
            <div className="muted">
              {language === 'zh-Hant'
                ? '暫時未有完成的批次結果；完成後會留在這裡，方便直接打開策略表現或 WFA。'
                : 'No completed batch results yet. Completed jobs will stay here with links to Metrics or WFA.'}
            </div>
          ) : null}
          {batchResultJobs.map((job: any) => (
            <div key={job.job_id} className="run-card">
              <div className="run-card-header">
                <div>
                  <div className="run-card-title">
                    {formatDisplayLabel(String(job.display_label || job.label || ''))}
                  </div>
                  <div className="run-card-subtitle">{job.run_id}</div>
                </div>
                <StatusBadge status={job.status} />
              </div>
              <div className="run-card-actions">
                {job.module === 'autorunner' ? (
                  <Link
                    to="/metrics"
                    search={{ runId: job.run_id }}
                    className="inline-action"
                  >
                    {t('runCenter.openMetrics')}
                  </Link>
                ) : null}
                {['wfa', 'validation_workflow'].includes(String(job.module || '')) ? (
                  <Link
                    to="/wfa"
                    search={{ runId: job.run_id }}
                    className="inline-action"
                  >
                    {t('runCenter.openWalkForward')}
                  </Link>
                ) : null}
              </div>
            </div>
          ))}
        </div>
      </SectionCard>

      {pendingStopBatchId ? (
        <div className="confirm-modal-backdrop" role="presentation" onMouseDown={closeStopDialog}>
          <div
            className="confirm-modal"
            role="dialog"
            aria-modal="true"
            aria-labelledby="stop-batch-dialog-title"
            onMouseDown={(event) => event.stopPropagation()}
          >
            <div className="confirm-modal-kicker">
              {language === 'zh-Hant' ? '停止工作' : 'Stop Work'}
            </div>
            <h2 id="stop-batch-dialog-title" className="confirm-modal-title">
              {language === 'zh-Hant' ? '確定停止此批次？' : 'Stop this batch?'}
            </h2>
            <p className="confirm-modal-copy">
              {language === 'zh-Hant'
                ? `批次 ${pendingStopBatchId} 會停止。排隊中的工作會立即取消；若已有 run 檔案產生，系統會清除該 run 的半成品結果。`
                : `Batch ${pendingStopBatchId} will stop. Queued jobs are canceled immediately; if a run already produced files, partial run artifacts will be removed.`}
            </p>
            <div className="confirm-modal-actions">
              <button
                type="button"
                className="ghost-button"
                onClick={closeStopDialog}
                disabled={cancelBatchMutation.isPending}
              >
                {language === 'zh-Hant' ? '取消' : 'Cancel'}
              </button>
              <button
                type="button"
                className="batch-stop-button confirm-modal-danger"
                onClick={confirmStopBatch}
                disabled={cancelBatchMutation.isPending}
              >
                {cancelBatchMutation.isPending
                  ? language === 'zh-Hant' ? '停止中' : 'Stopping'
                  : language === 'zh-Hant' ? '確認停止' : 'Stop'}
              </button>
            </div>
          </div>
        </div>
      ) : null}
    </div>
  )
}
