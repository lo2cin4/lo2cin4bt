import { memberEmbed } from '../memberEmbed'
import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link } from '../routing'

import { api, createBatchSocket, AppApiError, type RunCenterModule } from '../api'
import { subscribeBatchSocket } from './batchSocketSubscriptions'
import { unsupportedConfigMessage, useRunCenterCopy as useCopy } from './runCenterCopy'
import { SectionCard } from '../components/SectionCard'
import { StatusBadge } from '../components/StatusBadge'
import { useAppStore } from '../store'
import type { Language } from '../i18n'
import { localizeExampleNote } from '../i18n/exampleNotes'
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
  if (language !== 'zh-Hant' || /\.json$/i.test(value.trim())) return value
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
    validation_workflow: 'WFA',
    app_export: '應用匯出',
    postprocessing: '結果整理',
    completed: '完成',
    failed: '失敗',
  }
  return names[stage] || stage.replace(/_/g, ' ')
}

function jobStatusClass(status: unknown) {
  const normalized = String(status || 'unknown').toLowerCase()
  if (normalized === 'completed') return 'job-row-completed'
  if (normalized === 'partial') return 'job-row-partial'
  if (normalized === 'failed') return 'job-row-failed'
  if (normalized === 'canceled') return 'job-row-canceled'
  if (normalized === 'canceling') return 'job-row-canceling'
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
  return ['queued', 'running', 'canceling'].includes(String(status || '').toLowerCase())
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
  const percent = total > 0 ? Math.round((done / total) * 100) : 0
  return { total, done, percent }
}

function isBatchCancelable(batch: Record<string, any>) {
  if (!isActiveBatchStatus(batch.status)) return false
  const jobs = Array.isArray(batch.jobs) ? batch.jobs : []
  return jobs.some((job: any) => isActiveBatchStatus(job?.status) && !isCancelRequested(job))
}

function parseTimeMs(value: unknown) {
  const parsed = Date.parse(String(value || ''))
  return Number.isFinite(parsed) ? parsed : null
}

function formatMonitorTime(ms: number) {
  const seconds = Math.max(0, Math.floor(ms / 1000))
  return String(Math.floor(seconds / 60)).padStart(2, '0') + ':' + String(seconds % 60).padStart(2, '0')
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
  items, selected, onChange, emptyMessage, language,
}: {
  items: ConfigItem[]
  selected: string[]
  onChange: (value: string[]) => void
  emptyMessage: string
  language: Language
}) {
  const t = useCopy(language)
  const [search, setSearch] = useState('')
  const searchInput = useRef<HTMLInputElement>(null)
  const [filter, setFilter] = useState<'all' | 'builtin' | 'custom' | 'selected'>(
    () => items.some(item => item.catalog_kind === 'builtin') ? 'builtin' : 'all',
  )
  const sorted = useMemo(() => [...items].sort(compareConfigNewestFirst), [items])
  const query = search.trim().toLowerCase()
  const filtered = useMemo(() => sorted.filter(item => {
    if (filter === 'selected') return selected.includes(item.value)
    const kind = item.catalog_kind === 'builtin' ? 'builtin' : 'custom'
    return (filter === 'all' || filter === kind) &&
      [item.display_label, item.filename, item.label].some(value => value?.toLowerCase().includes(query))
  }), [sorted, filter, selected, query])

  return (
    <section className="section-card selector-card" aria-label={t('runCenter.configs')}>
      <div className="selector-toolbar">
        <div role="group" aria-label={t('runCenter.category')}>
          {(['all', 'builtin', 'custom', 'selected'] as const).map(kind => (
            <button type="button" className="ghost-button" key={kind} aria-pressed={filter === kind} onClick={() => setFilter(kind)}>
              {t(`runCenter.filter.${kind}`)}{kind === 'selected' && ` ${selected.length}`}
            </button>
          ))}
        </div>
        <div className="selector-search">
          <input type="search" className="text-input" ref={searchInput} aria-label={t('runCenter.searchConfig')}
            placeholder={t('runCenter.searchConfig')} value={search} onChange={event => setSearch(event.target.value)} />
          {search && <button type="button" className="ghost-button" aria-label={t('runCenter.clearSearch')}
            onClick={() => { setSearch(''); searchInput.current?.focus() }}>×</button>}
        </div>
        <div role="group" aria-label={t('runCenter.selection')}>
          <button type="button" className="ghost-button" disabled={!filtered.length}
            title={t('runCenter.selectVisible')} onClick={() => onChange([...new Set([...selected, ...filtered.map(item => item.value)])])}>
            {t('runCenter.selectAll')}
          </button>
          <button type="button" className="ghost-button" disabled={!filtered.length} onClick={() => {
            const next = new Set(selected)
            for (const {value} of filtered) {
              if (next.has(value)) next.delete(value)
              else next.add(value)
            }
            onChange([...next])
          }}>
            {t('runCenter.invertSelection')}
          </button>
          <button type="button" className="ghost-button" disabled={!selected.length} onClick={() => onChange([])}>
            {t('runCenter.clearSelection')}
          </button>
        </div>
      </div>
      <div className="checkbox-list">
        {!filtered.length && <div className="selector-empty-state">
          {items.length ? t('runCenter.noMatching') : emptyMessage}
          {items.length > 0 && (search || filter !== 'all') && <button type="button" className="ghost-button"
            onClick={() => { setSearch(''); setFilter('all') }}>{t('runCenter.clearFilters')}</button>}
        </div>}
        {filtered.map(item => {
          const original = item.display_label || item.filename || item.label
          const parts = configLabelParts(original)
          return (
            <label key={item.value} className="checkbox-row" title={`${original} · ${item.value}`}>
              <input type="checkbox" aria-label={original} checked={selected.includes(item.value)}
                onChange={event => onChange(event.target.checked
                  ? [...selected, item.value] : selected.filter(value => value !== item.value))} />
              <span className="checkbox-label-block">
                <span className="checkbox-label-main">
                  <span>{formatRunCenterLabel(parts.main, language)}</span>
                  {item.badges?.map(badge => <span key={badge} className="mini-badge">{formatBadge(badge, language)}</span>)}
                </span>
                {parts.detail && <small className="checkbox-label-subtle">{parts.detail}</small>}
              </span>
            </label>
          )
        })}
      </div>
    </section>
  )
}

type ConfigDraft = {
  path: string
  content: string
  original: string
  hash: string
  checked: boolean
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
  const [activeModule, setActiveModule] = useState<RunCenterModule>('autorunner')
  const [openedWfa, setOpenedWfa] = useState(false)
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
  const [draft, setDraft] = useState<ConfigDraft | null>(null)
  const [editorBusy, setEditorBusy] = useState(false)
  const [editorFeedback, setEditorFeedback] = useState('')
  const [debugOpen, setDebugOpen] = useState(false)
  const [armedStop, setArmedStop] = useState<{ id: string; deadline: number } | null>(null)
  const [stoppingAt, setStoppingAt] = useState<Record<string, number>>({})
  const stopInFlight = useRef(new Set<string>())
  const [openJobLogs, setOpenJobLogs] = useState<string[]>([])
  const socketsRef = useRef<Record<string, { dispose: () => void }>>({})
  const trackedBatchIdsRef = useRef(trackedBatchIds)
  trackedBatchIdsRef.current = trackedBatchIds
  const syncedCompletedRunIdsRef = useRef<Set<string>>(new Set())

  useEffect(() => {
    if (memberEmbed) return
    const root = document.documentElement
    if (root.hasAttribute('data-overview-font-ready')) return

    const displayFont = '700 1em "Shippori Mincho"'
    if (document.fonts.check(displayFont, 'lo2cin4bt')) {
      root.setAttribute('data-overview-font-ready', '')
      return
    }

    // Draw the terminal controls before starting the full display-font request.
    let loadFrame = 0
    const paintFrame = requestAnimationFrame(() => {
      loadFrame = requestAnimationFrame(() => {
        void document.fonts.load(displayFont, 'lo2cin4bt').finally(() => {
          root.setAttribute('data-overview-font-ready', '')
        }).catch(() => { /* Keep the existing fallback if the local file cannot load. */ })
      })
    })
    return () => {
      cancelAnimationFrame(paintFrame)
      cancelAnimationFrame(loadFrame)
    }
  }, [])

  const capabilities = useQuery({
    queryKey: ['strategy-capabilities'],
    queryFn: api.strategyCapabilities,
    enabled: Boolean(draft),
    staleTime: Infinity,
  })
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
    mutationFn: api.createBatch,
    onSuccess: (data) => {
      addBatchId(data.batch_id)
      mergeLiveBatch(data)
      setRunCenterFeedback('')
      setLastDebugError(null)
      queryClient.invalidateQueries({ queryKey: ['live-status'] })
      queryClient.invalidateQueries({ queryKey: ['live-status'] })
    },
    onError: (error: unknown) => {
      console.debug('[RunCenter] run_center_batch_submit_failed', error)
      const guidance = error instanceof AppApiError ? unsupportedConfigMessage(error, language) : undefined
      setRunCenterFeedback(guidance ?? operationErrorLabel('run_center_batch_submit_failed', language))
      setLastDebugError({
        operation: 'run_center_batch_submit_failed',
        timestamp: new Date().toISOString(),
        error: debugErrorPayload(error),
      })
    },
  })
  function clearOptimisticStop(id: string) {
    setStoppingAt(previous => {
      if (!(id in previous)) return previous
      const next = { ...previous }
      delete next[id]
      return next
    })
  }

  const cancelBatchMutation = useMutation({
    mutationFn: (batchId: string) => api.cancelBatch(batchId),
    onSuccess: (data, id) => {
      stopInFlight.current.delete(id)
      mergeLiveBatch(data)
      clearOptimisticStop(id)
      setRunCenterFeedback('')
      setLastDebugError(null)
      queryClient.invalidateQueries({ queryKey: ['live-status'] })
      queryClient.invalidateQueries({ queryKey: ['live-status'] })
    },
    onError: (error: unknown, id) => {
      stopInFlight.current.delete(id)
      clearOptimisticStop(id)
      void refreshBatch(id)
      console.debug('[RunCenter] run_center_batch_cancel_failed', error)
      setRunCenterFeedback(
        language === 'zh-Hant'
          ? '停止工作失敗，請打開 DEBUG 面板查看錯誤。'
          : 'Unable to stop the batch. Open the debug panel for details.',
      )
      setLastDebugError({
        operation: 'run_center_batch_cancel_failed',
        batch_id: id,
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
      queryClient.invalidateQueries({ queryKey: ['live-status'] })
      queryClient.invalidateQueries({ queryKey: ['live-status'] })
    }

    if (wfaJobs.length > 0) {
      const latestWfaRunId = String(wfaJobs[wfaJobs.length - 1]?.run_id || '')
      if (latestWfaRunId) {
        setSelectedWfaRunId(latestWfaRunId)
      }
      queryClient.invalidateQueries({ queryKey: ['wfa-runs'] })
      queryClient.invalidateQueries({ queryKey: ['live-status'] })
      queryClient.invalidateQueries({ queryKey: ['live-status'] })
    }
  }, [queryClient, setSelectedMetricsRunId, setSelectedWfaRunId])

  useEffect(() => {
    if (!trackedBatchIds.length) return
    setNowMs(Date.now())
    const timer = window.setInterval(() => setNowMs(Date.now()), 1000)
    return () => window.clearInterval(timer)
  }, [trackedBatchIds.length])

  useEffect(() => {
    if (!armedStop) return
    const clear = () => setArmedStop(null)
    const timer = window.setTimeout(clear, Math.max(0, armedStop.deadline - Date.now()))
    const onKeyDown = (event: KeyboardEvent) => { if (event.key === 'Escape') clear() }
    window.addEventListener('keydown', onKeyDown)
    return () => {
      window.clearTimeout(timer)
      window.removeEventListener('keydown', onKeyDown)
    }
  }, [armedStop])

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
    return <div className="page-loading" role="status">{t('common.loading.runCenter')}</div>
  }
  if (configsQuery.error || !configsQuery.data) {
    return <div className="page-error">{t('runCenter.unableConfigs')}</div>
  }
  const autorunnerItems: ConfigItem[] = Array.isArray(configsQuery.data.autorunner) ? configsQuery.data.autorunner : []
  const wfaItems: ConfigItem[] = Array.isArray(configsQuery.data.wfa) ? configsQuery.data.wfa : []
  const formatDisplayLabel = (value: string) => formatRunCenterLabel(value, language)

  const submitBatch = (module: RunCenterModule, configPaths: string[]) => {
    if (configPaths.length === 0) {
      return
    }
    batchMutation.mutate({ module, config_paths: configPaths })
  }
  const openFolder = (target: string) => {
    folderMutation.mutate(target)
  }
  function stopBatch(id: string) {
    if (stopInFlight.current.has(id) || id in stoppingAt) return
    const now = Date.now()
    if (armedStop?.id !== id || now >= armedStop.deadline) {
      setArmedStop({ id, deadline: now + 3000 })
      return
    }
    stopInFlight.current.add(id)
    setArmedStop(null)
    setNowMs(now)
    setStoppingAt(previous => ({ ...previous, [id]: now }))
    cancelBatchMutation.mutate(id)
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
      completed_at: batch.completed_at,
      jobs: Array.isArray(batch?.jobs) ? batch.jobs : [],
    }))
  const batchResultJobs = safeBatches.flatMap((batch) =>
    batch.jobs
      .filter((job: any) => ['completed', 'partial'].includes(String(job?.status || '').toLowerCase()) && job?.run_id)
      .map((job: any) => ({ ...job, batch_id: batch.batch_id })),
  )

  const moduleItems = activeModule === 'autorunner' ? autorunnerItems : wfaItems
  const selected = activeModule === 'autorunner' ? selectedAutorunner : selectedWfa
  const setSelected = activeModule === 'autorunner' ? setSelectedAutorunner : setSelectedWfa
  const selectedItems = selected.map(path => moduleItems.find(item => item.value === path))
  const single = selected.length === 1 ? selectedItems[0] : undefined
  const examples = moduleItems.filter(item => item.catalog_kind === 'builtin')
  const example = examples.find(item => /QQQ\s*\|\s*Daily SMA Cross/i.test(item.display_label || item.label)) || examples[0]
  const exampleName = example && configLabelParts(example.display_label || example.label).main
  const selectionSummary = single && [
    t(single.catalog_kind === 'builtin' ? 'runCenter.filter.builtin' : 'runCenter.filter.custom'),
    configLabelParts(single.display_label || single.filename || single.label).detail,
    single.summary?.source,
  ].filter((value): value is string => typeof value === 'string' && Boolean(value) && value !== 'unknown').join(' · ')
  const submitLabel = t(activeModule === 'autorunner' ? 'runCenter.runBacktestBatch' : 'runCenter.runWfaBatch')
  const workspaceTitle = t('runCenter.workbench')
  const hasTracking = safeBatches.length > 0
  const engineStatus = commandCenterQuery.error ? 'runCenter.engineUnavailable'
    : commandCenterQuery.data ? 'runCenter.engineReady' : 'runCenter.engineLoading'

  function closeEditor() {
    if (editorBusy || (draft && draft.content !== draft.original && !window.confirm(t('runCenter.discardDraft')))) return false
    setDraft(null)
    setEditorFeedback('')
    return true
  }

  function selectConfigs(paths: string[]) {
    if (sameIds(selected, paths)) return
    if (draft || editorBusy) {
      if (!closeEditor()) return
    }
    setSelected(paths)
  }

  function switchModule(module: RunCenterModule) {
    if (module === activeModule || !closeEditor()) return
    if (module === 'wfa') setOpenedWfa(true)
    setActiveModule(module)
  }

  function configName(item: ConfigItem) {
    return formatDisplayLabel(configLabelParts(item.display_label || item.filename || item.label).main)
  }

  function editorError(error: unknown) {
    return error instanceof AppApiError ? unsupportedConfigMessage(error, language) ?? error.detail : String(error)
  }

  async function openEditor() {
    if (!single || editorBusy || draft || activeModule !== 'autorunner') return
    setEditorBusy(true)
    setEditorFeedback('')
    try {
      const result = await api.readStrategyConfig(single.value)
      setDraft({ path: result.config_path, content: result.content, original: result.content, hash: result.content_sha256, checked: false })
    } catch (error) {
      setEditorFeedback(editorError(error))
    } finally {
      setEditorBusy(false)
    }
  }

  async function preflightEditor() {
    if (!draft || editorBusy) return
    setEditorBusy(true)
    setEditorFeedback('')
    setDraft({ ...draft, checked: false })
    try {
      await api.preflightStrategyConfig({ config_path: draft.path, content: draft.content })
      setDraft({ ...draft, checked: true })
      setEditorFeedback(t('runCenter.preflightPassed'))
    } catch (error) {
      setEditorFeedback(editorError(error))
    } finally {
      setEditorBusy(false)
    }
  }

  async function saveEditor() {
    if (!draft?.checked || editorBusy) return
    setEditorBusy(true)
    setEditorFeedback('')
    try {
      const result = await api.saveStrategyConfig({ config_path: draft.path, content: draft.content, expected_current_sha256: draft.hash })
      setDraft({ ...draft, original: draft.content, hash: result.content_sha256, checked: false })
      setEditorFeedback(`${t('runCenter.savedConfig')} ${result.backup_path || '—'}`)
      void queryClient.invalidateQueries({ queryKey: ['run-center-configs'] })
    } catch (error) {
      setEditorFeedback(editorError(error))
    } finally {
      setEditorBusy(false)
    }
  }

  return (
    <div className="run-center-page">
      <header className="run-module-bar">
        <h1 className="section-title">{t('runCenter.title')}</h1>
        <div className="run-module-tabs" role="group" aria-label={t('runCenter.module')}>
          <button type="button" className="ghost-button" aria-pressed={activeModule === 'autorunner'}
            onClick={() => switchModule('autorunner')}>{t('workflow.backtests')} ({autorunnerItems.length})</button>
          <button type="button" className="ghost-button" aria-pressed={activeModule === 'wfa'}
            onClick={() => switchModule('wfa')}>{t('workflow.walkForward')} ({wfaItems.length})</button>
        </div>
        <div className="run-folder-actions">
          <button type="button" className="ghost-button" disabled={folderMutation.isPending}
            onClick={() => openFolder(activeModule)}>{t('runCenter.openWorkspace')}</button>
          <button type="button" className="ghost-button" disabled={folderMutation.isPending}
            onClick={() => openFolder(`${activeModule}-output`)}>{t('runCenter.openOutput')}</button>
        </div>
      </header>

      {hasTracking && <div className="run-enter run-monitor"><SectionCard title={t('runCenter.runningJobs')}>
        <div className="batch-list">
          {safeBatches.map(batch => {
            const { batch_id: id, jobs } = batch
            const progress = batchProgress(batch)
            const displayStatus = batchDisplayStatus(batch)
            const terminal = isTerminalBatchStatus(batch.status)
            const requestedAt = stoppingAt[id] ?? jobs.reduce((earliest: number | null, job: any) => {
              const time = isCancelRequested(job) ? parseTimeMs(job.cancel_requested_at) : null
              return time === null ? earliest : Math.min(time, earliest ?? time)
            }, null)
            const stopping = !terminal && (requestedAt !== null || displayStatus === 'canceling')
            const armed = armedStop?.id === id
            const started = jobs.reduce((earliest: number | null, job: any) => {
              const time = parseTimeMs(job.started_at)
              return time === null ? earliest : Math.min(time, earliest ?? time)
            }, null)
            const elapsed = started === null ? '—' : formatMonitorTime((parseTimeMs(batch.completed_at) ?? nowMs) - started)
            let queuePosition = 0
            const orderedJobs = jobs.map((job: any) => ({
              job, position: job.status === 'queued' ? ++queuePosition : null,
            })).sort((left: {job: any}, right: {job: any}) =>
              Number(right.job.status === 'running') - Number(left.job.status === 'running'))
            return (
              <article className="batch-card" key={id} aria-label={formatModuleName(batch.module, t)} title={id}>
                <div className="batch-card-header">
                  {stopping ? <span className="batch-stopping" role="status">{t('runCenter.stoppingSafe')}</span>
                    : <StatusBadge status={displayStatus} />}
                  {stopping && <span className="muted">{t('runCenter.waited')} {formatMonitorTime(nowMs - (requestedAt ?? nowMs))}</span>}
                  <span>{t('runCenter.finishedCount')} {progress.done}/{progress.total}</span>
                  <span className="muted">{t('runCenter.elapsed')} {elapsed}</span>
                  <div className="batch-progress-track" role="progressbar" aria-label={t('runCenter.batchProgress')}
                    aria-valuenow={progress.percent} aria-valuemin={0} aria-valuemax={100}>
                    <div className="batch-progress-fill" style={{ transform: `scaleX(${progress.percent / 100})` }} />
                  </div>
                  {isBatchCancelable(batch) && !stopping && <button type="button" className="batch-stop-button"
                    data-confirm={armed} onClick={() => stopBatch(id)}
                    title={armed ? t('runCenter.stopWarning') : undefined}>
                    {t(armed ? 'runCenter.stopAgain' : 'runCenter.stop')}
                  </button>}
                </div>
                {lastDebugError?.operation === 'run_center_batch_cancel_failed' && lastDebugError.batch_id === id && (
                  <small className="muted" role="alert">{runCenterFeedback}</small>
                )}
                {staleBatchIds.includes(id) && <small className="muted">{t('runCenter.refreshRetry')}</small>}
                {orderedJobs.map(({job, position}: {job: any; position: number | null}) => {
                  const status = jobDisplayStatus(job)
                  const stage = stageProgress(job)
                  const timing = jobTiming(job, nowMs, language)
                  const label = formatDisplayLabel(String(job.display_label || job.label || ''))
                  const jobKey = `${id}/${job.job_id}`
                  const open = openJobLogs.includes(jobKey)
                  const structuredProgress = open && formatStructuredProgressLabel(job.progress, language)
                  const stageLabel = position !== null ? `${t('runCenter.queuePosition')} #${position}`
                    : formatJobStage(job.stage || status, language)
                  const startedAt = parseTimeMs(job.started_at)
                  const jobElapsed = startedAt === null ? '—' : formatMonitorTime((parseTimeMs(job.completed_at) ?? nowMs) - startedAt)
                  return (
                    <details className="run-job" key={jobKey} onToggle={event => {
                      const expanded = event.currentTarget.open
                      setOpenJobLogs(current => expanded
                        ? current.includes(jobKey) ? current : [...current, jobKey]
                        : current.filter(value => value !== jobKey))
                    }}>
                      <summary className={`job-row ${jobStatusClass(status)}`}>
                        <span className="job-rail-marker" aria-hidden="true" />
                        <span title={label}>{label}</span>
                        <span className="muted" title={stageLabel}>{stageLabel}</span>
                        <span className="muted">{jobElapsed}</span>
                        <span className="job-stage-meter" role="progressbar" aria-label={t('runCenter.jobProgress')}
                          aria-valuemin={0} aria-valuemax={100} aria-valuenow={stage.percent}>
                          <span className="job-stage-meter-fill" style={{ transform: `scaleX(${stage.percent / 100})` }} />
                        </span>
                        <span className="job-log-toggle">{t('runCenter.jobLog')}</span>
                      </summary>
                      {open && <div className="job-details">
                        {jobStatusMessage(job, language)?.text}
                        {structuredProgress && <div>{structuredProgress}</div>}
                        <small>{timing.updated}{timing.stale ? ` · ${t('runCenter.staleJob')}` : ''}</small>
                        <pre className="log-view job-log-view">{selectJobLogEntries(job, 8)
                          .map((line: unknown) => formatRunLogLine(line, language, undefined, formatJobStage))
                          .join('\n') || t('runCenter.noLogsYet')}</pre>
                      </div>}
                    </details>
                  )
                })}
              </article>
            )
          })}
        </div>
      </SectionCard></div>}

      <div className="run-workspace">
        <div>
          <div hidden={activeModule !== 'autorunner'}>
            <ConfigSelector items={autorunnerItems} selected={selectedAutorunner} language={language}
              onChange={selectConfigs} emptyMessage={backtestConfigEmptyMessage(language)} />
          </div>
          {openedWfa && <div hidden={activeModule !== 'wfa'}>
            <ConfigSelector items={wfaItems} selected={selectedWfa} language={language}
              onChange={selectConfigs}
            emptyMessage={wfaConfigEmptyMessage(language)} />
          </div>}
        </div>
        <section className="section-card run-workbench" aria-labelledby="run-workbench-title">
          <h2 id="run-workbench-title">{workspaceTitle}</h2>
          <div className="run-enter" key={selected.length === 0 ? 'none' : single ? 'single' : 'multiple'}>
            {selected.length === 0 ? (
              <>
                <p className="muted">{t('runCenter.workbenchHint')}</p>
                {example && <p className="muted">{t('runCenter.recommended')} <button type="button" className="ghost-button"
                  onClick={() => selectConfigs([example.value])}>{formatDisplayLabel(exampleName || example.label)}</button></p>}
              </>
            ) : (
              <>
                {single ? (
                  <div className="run-selection">
                    <strong>{configName(single)}</strong>
                    {selectionSummary && <small className="muted">{selectionSummary}</small>}
                    {Array.isArray(single.summary?.notes) && single.summary.notes
                      .filter((note): note is string => typeof note === 'string' && note.length > 0)
                      .map((note, index) => <p key={index}>{single.catalog_kind === 'builtin' ? localizeExampleNote(note, language) : note}</p>)}
                  </div>
                ) : (
                  <ul className="run-selected-list">
                    {selected.map((path, index) => {
                      const item = selectedItems[index]
                      const name = item ? configName(item) : path
                      return <li key={path}>
                        <span title={name}>{name}</span>
                        <button type="button" className="ghost-button" aria-label={`${t('runCenter.removeSelection')} ${name}`}
                          onClick={() => selectConfigs(selected.filter(value => value !== path))}>×</button>
                      </li>
                    })}
                  </ul>
                )}
                <div className="run-workbench-actions">
                  <button type="button" className="run-submit-button" disabled={batchMutation.isPending || editorBusy}
                    onClick={() => submitBatch(activeModule, selected)}>{submitLabel} ({selected.length})</button>
                  {single && single.catalog_kind !== 'builtin' && activeModule === 'autorunner' && !draft && <button type="button" className={editorBusy ? 'secondary-button inline-loading' : 'secondary-button'}
                    aria-busy={editorBusy} disabled={editorBusy} onClick={() => void openEditor()}>{t('runCenter.editConfig')}</button>}
                </div>
                {!single && activeModule === 'autorunner' && <p className="muted">{t('runCenter.editOneHint')}</p>}
                {activeModule === 'wfa' && <p className="muted">{t('runCenter.wfaEditHint')}</p>}
              </>
            )}
          </div>
          {draft && <div className="run-editor run-enter">
            <label htmlFor="strategy-config-editor-content" title={draft.path}>{t('runCenter.configJson')}</label>
            {capabilities.data?.schema_version === 'strategy_capabilities.v1' && <details>
              <summary>{language === 'zh-Hant' ? '策略積木與資料來源' : 'Strategy blocks and data sources'}</summary>
              <p>{Object.keys(capabilities.data.connectors).join(', ')}</p>
              {Object.entries(capabilities.data.operations_by_usage_site).map(([site, operations]) =>
                <p key={site}><strong>{site}</strong> {operations.join(', ')}</p>)}
              <p>{language === 'zh-Hant' ? '請先驗證設定，確認所選組合可執行。' : 'Run preflight to check your specific combination.'}</p>
            </details>}
            <textarea id="strategy-config-editor-content" className="text-input" value={draft.content}
              readOnly={editorBusy} spellCheck={false} rows={12} onChange={event => {
                setEditorFeedback('')
                setDraft({ ...draft, content: event.target.value, checked: false })
              }} />
            <div className="run-workbench-actions">
              <button type="button" className="ghost-button" disabled={editorBusy}
                onClick={() => void preflightEditor()}>{t('runCenter.preflight')}</button>
              <button type="button" className="secondary-button" disabled={editorBusy || !draft.checked}
                onClick={() => void saveEditor()}>{t('runCenter.saveConfig')}</button>
              <button type="button" className="ghost-button" disabled={editorBusy}
                onClick={closeEditor}>{t('runCenter.closeEditor')}</button>
            </div>
          </div>}
          {editorFeedback && <p role="status">{editorFeedback}</p>}
        </section>
      </div>

      {runCenterFeedback && lastDebugError?.operation !== 'run_center_batch_cancel_failed' && <div className="research-feedback-banner" role="status">{runCenterFeedback}</div>}
      <details className="run-tracking" id="run-center-debug-panel" onToggle={event => setDebugOpen(event.currentTarget.open)}>
        <summary>
          {hasTracking || lastDebugError ? t('runCenter.details')
            : <><span className="run-engine" data-ready={Boolean(commandCenterQuery.data && !commandCenterQuery.error)}>{t(engineStatus)}</span>
              {' · '}{t('runCenter.noTrackedBatches')}</>}
        </summary>
        {debugOpen && <pre className="log-view">{JSON.stringify({
          last_error: lastDebugError, batches: safeBatches.map(batchDebugPayload),
        }, null, 2)}</pre>}
      </details>

      {batchResultJobs.length > 0 && <div className="run-enter"><SectionCard title={t('runCenter.batchResults')}>
        <div className="run-card-list">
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
      </SectionCard></div>}

    </div>
  )
}
