import { useEffect, useRef, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Link } from '../routing'

import { api } from '../api'
import { SectionCard } from '../components/SectionCard'
import { StatusBadge } from '../components/StatusBadge'
import { useCopy } from '../i18n'
import { useAppStore } from '../store'
import type { Language } from '../i18n'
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

function formatModuleName(value: string, t: ReturnType<typeof useCopy>, language: Language) {
  const normalized = value.toLowerCase()
  if (normalized === 'autorunner') return t('workflow.backtests')
  if (normalized === 'validation_workflow' || normalized === 'wfa') return t('workflow.walkForward')
  if (normalized === 'statanalyser') return t('workflow.factorAnalysis')
  return moduleLabel(value, language)
}

export function CommandCenterPage() {
  const language = useAppStore((state) => state.language)
  const t = useCopy(language)
  const [page, setPage] = useState(1)
  const [pageSize, setPageSize] = useState<CommandCenterPageSize>(10)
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
    refetchOnMount: 'always',
    refetchOnWindowFocus: false,
  })
  useEffect(() => {
    if (!data) return
    const current = (data.active_batches || []).map((batch: any) => String(batch.batch_id))
    if (previousActiveIds.current?.some((id) => !current.includes(id))) {
      queryClient.invalidateQueries({ queryKey: ['command-center'] })
    }
    previousActiveIds.current = current
  }, [data, queryClient])

  const successfulRuns = Array.isArray(history.data?.successful_runs)
    ? history.data.successful_runs
    : []
  const pagination = paginateRows(successfulRuns, page, pageSize)

  useEffect(() => {
    setPage((current) => Math.min(Math.max(current, 1), pagination.totalPages))
  }, [pagination.totalPages])

  if (isLoading) {
    return <div className="page-loading">{t('commandCenter.loading')}</div>
  }
  if (error || !data) {
    return <div className="page-error">{t('commandCenter.unable')}</div>
  }

  const activeBatches = Array.isArray(data.active_batches) ? data.active_batches : []
  const completedByModule = history.data?.resource_snapshot.completed_by_module || {}
  const failedByModule = history.data?.resource_snapshot.failed_by_module || {}
  const moduleCount = (source: Record<string, number>, key: string) => Number(source[key] || 0)
  const failedBreakdown = [
    moduleCount(failedByModule, 'autorunner'),
    moduleCount(failedByModule, 'validation_workflow'),
    moduleCount(failedByModule, 'statanalyser'),
  ]

  return (
    <div className="page-stack metrics-cosmos command-center-page">
      <SectionCard
        title={t('commandCenter.title')}
      >
        <div className="command-center-hero">
          <div className="command-center-copy">
            <div className="hero-line">
              {activeBatches.length > 0
                ? `${activeBatches.length} ${t('commandCenter.activeRunning')}`
                : t('commandCenter.noActiveBatch')}
            </div>
            <Link to="/run-center" className="inline-action-button inline-action-button-compact">{t('commandCenter.openRunCenter')}</Link>
          </div>
          <div className="command-center-kpis command-center-kpis-corner">
            <div className="metric-card compact">
              <div className="metric-label">{t('commandCenter.running')}</div>
              <div className="metric-value">{data.resource_snapshot.active_batch_count}</div>
            </div>
            <div className="metric-card compact">
              <div className="metric-label">{t('commandCenter.completedJobs')}</div>
              <div className="metric-value">{history.data?.resource_snapshot.successful_runs ?? '—'}</div>
            </div>
            <div className="metric-card compact">
              <div className="metric-label">{t('commandCenter.failed')}</div>
              <div className="metric-value">{history.data?.resource_snapshot.failed_runs ?? '—'}</div>
            </div>
            <div className="system-detail-line" title={history.data?.resource_snapshot.latest_result_time || undefined}>
              <span>{t('commandCenter.latestResult')}: {history.data?.resource_snapshot.latest_result_time?.replace('T', ' ') || '—'}</span>
              <span>{t('commandCenter.capacity')} {data.resource_snapshot.scheduler_capacity} · {t('commandCenter.cpu')} {data.resource_snapshot.cpu_count}</span>
              <span>
              {history.data ? <>{t('commandCenter.completedBreakdown')}: {t('workflow.factorAnalysis')} {moduleCount(completedByModule, 'statanalyser')} | {t('workflow.backtests')} {moduleCount(completedByModule, 'autorunner')} | {t('workflow.walkForward')} {moduleCount(completedByModule, 'validation_workflow')}</> : '—'}
              </span>
            {failedBreakdown.some((count) => count > 0) ? (
              <span>
                {t('commandCenter.failedBreakdown')}: {t('workflow.factorAnalysis')} {failedBreakdown[2]} | {t('workflow.backtests')} {failedBreakdown[0]} | {t('workflow.walkForward')} {failedBreakdown[1]}
              </span>
            ) : null}
            </div>
          </div>
        </div>
      </SectionCard>

      <SectionCard title={t('commandCenter.activeBatches')}>
        {activeBatches.length === 0 ? (
          <div className="muted">{t('commandCenter.noActiveBatches')}</div>
        ) : (
          <div className="run-card-list">
            {activeBatches.map((batch: any) => (
              <div key={batch.batch_id} className="run-card">
                <div className="run-card-header">
                  <div>
                    <div className="run-card-title">{formatModuleName(String(batch.module || ''), t, language)}</div>
                    <div className="run-card-subtitle">{batch.batch_id}</div>
                  </div>
                  <StatusBadge status={batch.status} />
                </div>
                <div className="run-card-meta">
                  {Array.isArray(batch?.jobs) ? batch.jobs.length : 0} {t('commandCenter.jobs')}
                </div>
              </div>
            ))}
          </div>
        )}
      </SectionCard>

      <SectionCard title={t('commandCenter.successfulRuns')}>
        {history.isLoading && <div className="muted">{t('commandCenter.loading')}</div>}
        {history.error && <div className="page-error">{t('commandCenter.unable')}</div>}
        <div className="data-table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>{t('commandCenter.workflow')}</th>
                <th>{t('commandCenter.configFile')}</th>
                <th>{t('common.status')}</th>
                <th>{t('commandCenter.created')}</th>
                <th>{t('commandCenter.view')}</th>
              </tr>
            </thead>
            <tbody>
              {pagination.pageRows.map((run: any) => (
                <tr key={run.run_id}>
                  <td>{formatModuleName(String(run.module || run.module_display || ''), t, language)}</td>
                  <td>
                    <span className="table-label-main" title={run.run_id}>
                      {formatRunCenterLabel(
                        String(run.display_label || run.config_filename || run.primary_artifact_name || run.run_id),
                        language,
                      )}
                      {(run.label_badges || []).map((badge: string) => (
                        <span key={`${run.run_id}-${badge}`} className="mini-badge">
                          {badgeLabel(badge, language)}
                        </span>
                      ))}
                    </span>
                  </td>
                  <td>
                    <StatusBadge status={run.status} />
                  </td>
                  <td>{run.created_at || '—'}</td>
                  <td>
                    {run.module === 'autorunner' ? (
                      <Link
                        to="/metrics"
                        search={{ runId: run.run_id }}
                        className="inline-action-button inline-action-button-compact"
                      >
                        {t('commandCenter.viewMetrics')}
                      </Link>
                    ) : run.module === 'validation_workflow' ? (
                      <Link
                        to="/wfa"
                        search={{ runId: run.run_id }}
                        className="inline-action-button inline-action-button-compact"
                      >
                        {t('commandCenter.viewWalkForward')}
                      </Link>
                    ) : (
                      <Link to="/run-center" className="inline-action-button inline-action-button-compact">
                        {t('commandCenter.openRunCenter')}
                      </Link>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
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
                    className="ghost-button pagination-page-button"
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
            <span className="muted pagination-page-summary" aria-live="polite">
              {pagination.currentPage} / {pagination.totalPages}
            </span>
          </nav>
        </div>
      </SectionCard>
    </div>
  )
}
