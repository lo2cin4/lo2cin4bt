import { memberEmbed } from '../memberEmbed'
import { useEffect, useMemo, useRef, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Link } from '../routing'

import { api } from '../api'
import { StatusBadge } from '../components/StatusBadge'
import { useCopy } from '../i18n'
import { useAppStore } from '../store'
import type { CopyKey, Language } from '../i18n'
import { badgeLabel, moduleLabel } from '../uiVocabulary'
import {
  COMMAND_CENTER_PAGE_SIZES,
  PAGE_ELLIPSIS,
  pageNavigationItems,
  paginateRows,
  type CommandCenterPageSize,
} from './commandCenterPagination'

const zhLabelReplacements: Array<[RegExp, string]> = [
  [/\bPredictor Analysis\b/g, '因子分析'],
  [/\bFactor Analysis\b/g, '因子分析'],
  [/\bSingle Backtest\b/g, '單次回測'],
  [/\bPortfolio Backtest\b/g, '投資組合回測'],
  [/\bBacktests\b/g, '回測'],
  [/\bBacktest\b/g, '回測'],
  [/\bWalk-Forward\b/g, '前向分析 (WFA)'],
  [/\bRolling Windows\b/g, '前向分析視窗'],
  [/\bParameter Matrix\b/g, '參數矩陣'],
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

function formatModuleName(value: string, t: ReturnType<typeof useCopy>, language: Language) {
  const normalized = value.toLowerCase()
  if (normalized === 'autorunner') return t('workflow.backtests')
  if (normalized === 'validation_workflow' || normalized === 'wfa') return t('workflow.walkForward')
  if (normalized === 'statanalyser') return t('workflow.factorAnalysis')
  return moduleLabel(value, language)
}

type SuccessfulRun = {
  run_id: string
  module?: string
  module_display?: string
  display_label?: string
  config_filename?: string
  primary_artifact_name?: string
  label_badges?: string[]
  created_at?: string
  completed_at?: string
  status: string
  [key: string]: unknown
}

function runHistoryLabel(run: SuccessfulRun, t: ReturnType<typeof useCopy>, language: Language) {
  const label = formatRunCenterLabel(
    String(run.display_label || run.config_filename || run.primary_artifact_name || run.run_id), language,
  )
  const parts = label.split(' | ')
  const structured = parts.length >= 5 && /^\d{4}-\d{2}-\d{2}$/.test(parts[0]) && /^(執行|run) /i.test(parts[parts.length - 1])
  const title = structured ? parts.slice(1, -2).join(' · ') : label
  const date = structured ? parts[0] : String(run.created_at || '').slice(0, 10)
  const mode = structured ? parts[parts.length - 2] : formatModuleName(String(run.module || run.module_display || ''), t, language)
  const id = String(run.run_id || '').replace(/^\d{8}_/, '')
  return { label, title, details: [date, mode, id && `#${id}`].filter(Boolean).join(' · ') }
}

function displayTimestamp(value?: string) {
  const match = value?.match(/^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2})/)
  return match ? match[1] + ' ' + match[2] : value || '—'
}

const workflows = [
  { id: 'all', label: 'commandCenter.allWorkflows' },
  { id: 'autorunner', label: 'workflow.backtests' },
  { id: 'validation_workflow', label: 'commandCenter.filterWalkForward' },
] as const satisfies ReadonlyArray<{ id: string; label: CopyKey }>
type Workflow = (typeof workflows)[number]['id']

const noRuns: SuccessfulRun[] = []

function runDestination(run: SuccessfulRun) {
  switch (run.module) {
    case 'autorunner': return { to: '/metrics', search: { runId: run.run_id }, label: 'commandCenter.viewMetrics' } as const
    case 'validation_workflow': return { to: '/wfa', search: { runId: run.run_id }, label: 'commandCenter.viewWalkForward' } as const
    default: return { to: '/run-center', search: undefined, label: 'commandCenter.openRunCenter' } as const
  }
}

const terminalJobStates = new Set(['completed', 'partial', 'failed', 'canceled'])

export function CommandCenterPage() {
  const language = useAppStore((state) => state.language)
  const t = useCopy(language)
  const [page, setPage] = useState(1)
  const [pageSize, setPageSize] = useState<CommandCenterPageSize>(10)
  const [workflow, setWorkflow] = useState<Workflow>('all')
  const [search, setSearch] = useState('')
  const queryClient = useQueryClient()
  const previousActiveIds = useRef<string[] | null>(null)
  const { data, isLoading, error } = useQuery({
    queryKey: ['live-status'],
    queryFn: api.liveStatus,
    staleTime: 1000,
    refetchInterval: 2000,
  })
  const history = useQuery({
    queryKey: ['command-center'],
    queryFn: ({ signal }) => api.commandCenter(signal),
    staleTime: Infinity,
  })
  useEffect(() => {
    if (!data) return
    const current = (data.active_batches || []).map((batch: any) => String(batch.batch_id))
    if (previousActiveIds.current?.some((id) => !current.includes(id))) {
      queryClient.invalidateQueries({ queryKey: ['command-center'] })
    }
    previousActiveIds.current = current
  }, [data, queryClient])

  useEffect(() => {
    if (memberEmbed) return
    const root = document.documentElement
    if (root.hasAttribute('data-overview-font-ready')) return

    const displayFont = '700 1em "Shippori Mincho"'
    const brand = 'lo2cin4bt'
    if (document.fonts.check(displayFont, brand)) {
      root.setAttribute('data-overview-font-ready', '')
      return
    }

    // Let the overview paint before requesting the full local display font.
    let loadFrame = 0
    const firstFrame = requestAnimationFrame(() => {
      loadFrame = requestAnimationFrame(() => {
        void document.fonts.load(displayFont, brand).catch(() => []).then(() => {
          root.setAttribute('data-overview-font-ready', '')
        })
      })
    })
    return () => {
      cancelAnimationFrame(firstFrame)
      cancelAnimationFrame(loadFrame)
    }
  }, [])

  const successfulRuns = Array.isArray(history.data?.successful_runs)
    ? history.data.successful_runs as SuccessfulRun[]
    : noRuns
  const { latest, counts } = useMemo(() => {
    let latest: SuccessfulRun | undefined
    let latestTime = -Infinity
    const counts = { all: successfulRuns.length, autorunner: 0, validation_workflow: 0 }
    for (const run of successfulRuns) {
      if (run.module === 'autorunner' || run.module === 'validation_workflow') counts[run.module]++
      const time = Date.parse(run.completed_at || run.created_at || '') || 0
      if (time > latestTime) {
        latest = run
        latestTime = time
      }
    }
    return { latest, counts }
  }, [successfulRuns])

  const query = search.trim().toLowerCase()
  const visibleRuns = useMemo(() => {
    if (workflow === 'all' && !query) return successfulRuns
    return successfulRuns.filter(run => {
      if (workflow !== 'all' && run.module !== workflow) return false
      if (!query) return true
      const keys = [
        run.run_id, run.display_label, run.config_filename, run.primary_artifact_name,
        run.strategy_name, run.semantic_label, run.selector_label, run.canonical_stem, run.symbol, run.symbols,
        run.asset, run.assets, run.tags, run.labels, run.label_badges,
        formatRunCenterLabel(String(run.display_label || ''), language),
        ...(run.label_badges || []).map(badge => badgeLabel(badge, language)),
      ]
      return keys.flat().some(value => typeof value === 'string' && value.toLowerCase().includes(query))
    })
  }, [successfulRuns, workflow, query, language])
  const pagination = paginateRows(visibleRuns, page, pageSize)
  const filtered = workflow !== 'all' || Boolean(query)

  function updateSearch(value: string) {
    setSearch(value)
    setPage(1)
  }

  function clearFilters() {
    setWorkflow('all')
    updateSearch('')
  }

  useEffect(() => {
    setPage((current) => Math.min(Math.max(current, 1), pagination.totalPages))
  }, [pagination.totalPages])

  if (isLoading) {
    return <div className="page-loading" role="status">{t('commandCenter.loading')}</div>
  }
  if (error || !data) {
    return <div className="page-error">{t('commandCenter.unable')}</div>
  }

  const activeBatches = Array.isArray(data.active_batches) ? data.active_batches : []
  const live = data.resource_snapshot
  const archive = history.data?.resource_snapshot
  const breakdown = (counts?: Record<string, number>) => [
    [t('workflow.factorAnalysis'), counts?.statanalyser ?? 0],
    [t('workflow.backtests'), counts?.autorunner ?? 0],
    [t('workflow.walkForward'), counts?.validation_workflow ?? 0],
  ].map(([label, count]) => label + ' ' + count).join(' · ')

  const featured = latest && runHistoryLabel(latest, t, language)
  const destination = latest && runDestination(latest)
  const systemDetails = archive && [
    t('commandCenter.completedBreakdown') + ' · ' + breakdown(archive.completed_by_module),
    t('commandCenter.failedBreakdown') + ' · ' + breakdown(archive.failed_by_module),
    t('commandCenter.latestResult') + ' · ' + displayTimestamp(archive.latest_result_time),
  ].join('\n')

  return (
    <div className="command-center-page">
      <header className="cc-toolbar">
        <h1 className="section-title">{t('commandCenter.title')}</h1>
        <span className="cc-lamp muted" data-active={activeBatches.length > 0}
          title={activeBatches.length ? undefined : t('commandCenter.noActiveBatch')}>
          {t(activeBatches.length > 0 ? 'commandCenter.running' : 'commandCenter.ready')}
        </span>
      </header>

      <div className="cc-focus">
        <section className="section-card cc-panel cc-card" aria-labelledby="overview-featured">
          <div className="cc-toolbar">
            <h2 id="overview-featured">{t('commandCenter.featured')}</h2>
            {latest && <StatusBadge status={latest.status} />}
          </div>
          {featured && destination && latest ? <>
            <strong className="cc-feature" title={featured.label}>{featured.title}</strong>
            <small className="muted" title={latest.created_at}>
              {formatModuleName(latest.module || latest.module_display || '', t, language)}
              {' · '}{displayTimestamp(latest.created_at)}{' · #'}{latest.run_id}
            </small>
            <Link to={destination.to} search={destination.search} className="inline-action-button cc-open">
              {t(destination.label)} <span aria-hidden="true">→</span>
            </Link>
          </> : history.isPending || history.error ? (
            <span className="muted">{t(history.error ? 'commandCenter.unable' : 'commandCenter.loading')}</span>
          ) : <>
            <strong className="cc-feature">{t('commandCenter.noRuns')}</strong>
            <span className="muted">{t('commandCenter.chooseExampleHint')}</span>
            <Link to="/run-center" className="inline-action-button cc-open">
              {t('commandCenter.chooseExample')} <span aria-hidden="true">→</span>
            </Link>
          </>}
        </section>

        <section className="section-card cc-panel cc-card" aria-label={t('commandCenter.quickStart')}>
          <div className="cc-toolbar">
            <h2>{t('commandCenter.quickStart')}</h2>
            <Link to="/run-center" className="primary-button">{t('commandCenter.startBacktest')}</Link>
          </div>
          <div className="cc-steps muted">
            <Link to="/run-center"><span>①</span> {t('commandCenter.chooseStrategy')}</Link>
            <span aria-hidden="true">→</span>
            <Link to="/run-center"><span>②</span> {t('commandCenter.runBacktest')}</Link>
            <span aria-hidden="true">→</span>
            <Link to="/metrics"><span>③</span> {t('commandCenter.inspectMetrics')}</Link>
          </div>
          <dl className="cc-status">
            <div><dt>{t('commandCenter.running')}</dt><dd>{live.active_batch_count}</dd></div>
            <div><dt>{t('commandCenter.completedJobs')}</dt><dd>{archive?.successful_runs ?? '—'}</dd></div>
            <div><dt>{t('commandCenter.failed')}</dt><dd>{archive?.failed_runs ?? '—'}</dd></div>
          </dl>
          <small className="muted" title={systemDetails}>
            {t('commandCenter.capacity')} {live.scheduler_capacity} · {t('commandCenter.cpu')} {live.cpu_count}
            {systemDetails && <> · {t('commandCenter.moduleDetails')}</>}
          </small>
        </section>
      </div>

      {activeBatches.length > 0 && <section className="section-card cc-panel" aria-labelledby="overview-batches">
        <div className="cc-toolbar"><h2 id="overview-batches">{t('commandCenter.activeBatches')}</h2></div>
        {activeBatches.map((batch: any) => {
          const jobs = Array.isArray(batch.jobs) ? batch.jobs : []
          const settled = jobs.filter((job: any) => terminalJobStates.has(String(job?.status).toLowerCase())).length
          return <div className="cc-toolbar" key={batch.batch_id}>
            <div>
              <strong>{formatModuleName(String(batch.module || ''), t, language)}</strong>
              <small className="muted"> · {batch.batch_id}</small>
            </div>
            <span className="cc-actions">
              <span>{settled} / {jobs.length} {t('commandCenter.jobs')}</span>
              {jobs.length > 0 && <progress aria-label={t('commandCenter.batchProgress')} value={settled} max={jobs.length} />}
              <StatusBadge status={batch.status} />
            </span>
          </div>
        })}
      </section>}

      <section className="section-card cc-panel cc-history" aria-labelledby="overview-history">
        <div className="cc-toolbar">
          <h2 id="overview-history">{t('commandCenter.successfulRuns')}</h2>
          <button type="button" className={history.isFetching ? "ghost-button inline-loading" : "ghost-button"} disabled={history.isFetching} onClick={() => void history.refetch()}>
            {t(history.isFetching ? 'commandCenter.refreshing' : 'commandCenter.refresh')}
          </button>
        </div>
        <div className="cc-toolbar cc-filters">
          <div className="pagination-page-list" role="group" aria-label={t('commandCenter.workflow')}>
            {workflows.map(item => (
              <button key={item.id} type="button" className="ghost-button" aria-pressed={workflow === item.id}
                onClick={() => { setWorkflow(item.id); setPage(1) }}>
                {t(item.label)} ({counts[item.id]})
              </button>
            ))}
          </div>
          <div className="cc-search">
            <input type="search" className="text-input" value={search}
              aria-label={t('commandCenter.search')} placeholder={t('commandCenter.search')}
              onChange={event => updateSearch(event.target.value)} />
            {search && <button type="button" className="ghost-button" aria-label={t('commandCenter.clearSearch')}
              onClick={() => updateSearch('')}>×</button>}
          </div>
        </div>
        {filtered && visibleRuns.length === 0 && !history.isPending && !history.error && (
          <div className="cc-toolbar">
            <span className="muted" role="status">{t('commandCenter.noMatches')}</span>
            <button type="button" className="ghost-button" onClick={clearFilters}>{t('commandCenter.clearFilters')}</button>
          </div>
        )}
        {history.isLoading && <p className="inline-loading cc-detail" role="status">{t('commandCenter.loading')}</p>}
        {history.error && <div className="page-error">{t('commandCenter.unable')}</div>}
        <table className="data-table cc-table" role="table" aria-labelledby="overview-history">
          <thead role="rowgroup">
            <tr role="row">
              <th scope="col" className="cc-flow">{t('commandCenter.workflow')}</th>
              <th scope="col">{t('commandCenter.configFile')}</th>
              <th scope="col">{t('common.status')}</th>
              <th scope="col" className="cc-time muted">{t('commandCenter.created')}</th>
              <th scope="col" className="cc-view">{t('commandCenter.view')}</th>
            </tr>
          </thead>
          <tbody role="rowgroup">
            {pagination.pageRows.map((run) => {
              const { label, title, details } = runHistoryLabel(run, t, language)
              const workflow = formatModuleName(String(run.module || run.module_display || ''), t, language)
              const destination = runDestination(run)
              return <tr role="row" key={run.run_id}>
                <td role="cell" className="cc-flow">{workflow}</td>
                <td role="cell" className="cc-name">
                  <strong title={label}>{title}</strong>
                  <small className="muted" title={run.run_id}>
                    {details}
                    {(run.label_badges || []).map((badge: string) => (
                      <span key={badge} className="mini-badge">{badgeLabel(badge, language)}</span>
                    ))}
                  </small>
                </td>
                <td role="cell" className="cc-state"><StatusBadge status={run.status} /></td>
                <td role="cell" className="cc-time muted">
                  <span className="cc-mobile">{workflow} · </span>
                  <time dateTime={run.created_at || undefined} title={run.created_at || undefined}>{displayTimestamp(run.created_at)}</time>
                </td>
                <td role="cell" className="cc-view">
                  <Link to={destination.to} search={destination.search}
                    className="inline-action-button cc-open" aria-label={t(destination.label) + ' · ' + title}>
                    {t('commandCenter.view')} <span aria-hidden="true">→</span>
                  </Link>
                </td>
              </tr>
            })}
          </tbody>
        </table>
        <div className="pagination-row command-center-pagination">
          <label className="pagination-page-size">
            <span id="command-center-page-size-label">{t('commandCenter.pageSize')}</span>
            <select
              className="text-input text-input-compact"
              aria-labelledby="command-center-page-size-label"
              value={String(pageSize)}
              onChange={(event) => {
                setPageSize(Number(event.target.value) as CommandCenterPageSize)
                setPage(1)
              }}
            >
              {COMMAND_CENTER_PAGE_SIZES.map((size) => (
                <option key={size} value={size}>{language === 'zh-Hant' ? `每頁 ${size} 筆` : `${size} / page`}</option>
              ))}
            </select>
          </label>
          <nav className="pagination-pages" aria-label={t('commandCenter.pagination')}>
            <button
              className="ghost-button"
              disabled={pagination.currentPage <= 1}
              onClick={() => setPage((current) => Math.max(1, current - 1))}
            >
              {t('common.previous')}
            </button>
            <span className="pagination-page-list">
              {pageNavigationItems(pagination.totalPages, pagination.currentPage).map((pageItem, index) => (
                pageItem === PAGE_ELLIPSIS ? (
                  <span key={`ellipsis-${index}`} className="pagination-ellipsis" aria-hidden="true">…</span>
                ) : (
                  <button
                    key={pageItem}
                    className="ghost-button"
                    aria-current={pageItem === pagination.currentPage ? 'page' : undefined}
                    aria-label={`${t('commandCenter.page')} ${pageItem}${language === 'zh-Hant' ? ' 頁' : ''}`}
                    onClick={() => setPage(pageItem)}
                  >
                    {pageItem}
                  </button>
                )
              ))}
            </span>
            <button
              className="ghost-button"
              disabled={pagination.currentPage >= pagination.totalPages}
              onClick={() => setPage((current) => Math.min(pagination.totalPages, current + 1))}
            >
              {t('common.next')}
            </button>
            <span className="muted" aria-live="polite">
              {pagination.currentPage} / {pagination.totalPages}
            </span>
          </nav>
        </div>
      </section>
    </div>
  )
}
