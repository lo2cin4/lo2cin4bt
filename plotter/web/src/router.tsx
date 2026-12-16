import { lazy, Suspense, useEffect, useMemo, useState } from 'react'
import type { PropsWithChildren } from 'react'
import { useIsFetching, useQuery } from '@tanstack/react-query'

import { api } from './api'
import { AppShell } from './components/AppShell'
import { CustomSelect } from './components/CustomSelect'
import {supplementStrategyRuleEvidence} from './strategyPresentation'

import { StrategyRulesPanel, hasRenderableStrategySummary } from './components/StrategyRulesPanel'
import { Language, useCopy } from './i18n'
import { BrowserRouter, Link, useNavigate, useRouterState } from './routing'
import { useAppStore } from './store'
import { memberEmbed } from './memberEmbed'

const CommandCenterPage = lazy(() =>
  import('./pages/CommandCenterPage').then((module) => ({ default: module.CommandCenterPage })),
)
const RunCenterPage = lazy(() =>
  import('./pages/RunCenterPage').then((module) => ({ default: module.RunCenterPage })),
)
const MetricsOverviewPage = lazy(() =>
  import('./pages/MetricsOverviewPage').then((module) => ({ default: module.MetricsOverviewPage })),
)
const ParameterMatrixPage = lazy(() =>
  import('./pages/ParameterMatrixPage').then((module) => ({ default: module.ParameterMatrixPage })),
)
const WFAPage = lazy(() =>
  import('./pages/WFAPage').then((module) => ({ default: module.WFAPage })),
)
const BacktestsPage = lazy(() =>
  import('./pages/BacktestsPage').then((module) => ({ default: module.BacktestsPage })),
)
const CompositionPage = lazy(() => import('./pages/CompositionPage').then(module => ({ default: module.CompositionPage })))
const FactorResearchPage = lazy(() => import('./pages/FactorResearchPage'))
const ShareToolbar = lazy(() => import('./components/ShareToolbar').then(module => ({ default: module.ShareToolbar })))

function RouteFallback() {
  const language=useAppStore(state=>state.language)
  return <div className="page-loading" role="status">{language==='zh-Hant'?'載入頁面中…':'Loading page...'}</div>
}

function lazyPage(element: JSX.Element) {
  return <Suspense fallback={<RouteFallback />}>{element}</Suspense>
}

export function runNavigationOption(run: any, language: Language) {
  const summary = run?.strategy_summary || {}
  const rawGroup = String(summary.display_label || '').trim()
  const runDate = String(run?.created_at || '').slice(0, 10)
  const group = (rawGroup === String(run?.display_label || '').trim() && rawGroup.startsWith(`${runDate} | `) && /^\d{4}-\d{2}-\d{2}$/.test(runDate) ? rawGroup.slice(13) : rawGroup)
    || [summary.asset_label, String(summary.strategy_profile_id || '').replace(/_/g, ' ')].filter(Boolean).join(' · ')
    || (language==='zh-Hant'?'結果名稱未提供':'Result name unavailable')
  const candidates = Array.isArray(run?.navigation_candidates) ? run.navigation_candidates : []
  const candidateCount = Number.isSafeInteger(run?.candidate_count) && run.candidate_count >= 0
    ? run.candidate_count : candidates.length
  const parameters = run?.single_candidate_parameters ?? (candidates.length === 1 ? candidates[0]?.parameters : undefined)
  const singleParams = candidateCount === 1 && parameters && typeof parameters === 'object' && !Array.isArray(parameters)
    ? Object.entries(parameters).map(([key, value]) => `${key}=${String(value)}`).join(' · ') : ''
  const domains = summary.parameter_domains && typeof summary.parameter_domains === 'object' ? summary.parameter_domains : {}
  const domainLabel = Object.entries(domains).map(([key, raw]: [string, any]) => {
    if (Array.isArray(raw)) return `${key}: ${raw.join(', ')}`
    if (raw && Array.isArray(raw.values)) return `${key}: ${raw.values.join(', ')}`
    if (raw && raw.start !== undefined && raw.end !== undefined) return `${key}: ${raw.start}–${raw.end}${raw.step !== undefined ? ` / ${raw.step}` : ''}`
    return key
  }).join(' · ')
  const settings = singleParams || domainLabel || (language==='zh-Hant'?'固定配置':'Fixed configuration')
  const workflow = String(summary.workflow_label || summary.workflow_id || '').trim()
  const rawDate = String(run?.created_at || '').trim()
  const match = rawDate.match(/^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2})/)
  const date = match ? `${match[1]} ${match[2]}` : rawDate.slice(0, 10)
  const count = language === 'zh-Hant' ? `${candidateCount}組`
    : candidateCount === 1 ? '1 candidate' : `${candidateCount} candidates`
  const period = summary.start_date && summary.end_date ? `${summary.start_date} – ${summary.end_date}` : ''
  const runId = String(run.run_id || '')
  const suffix = runId.match(/^\d{8}_(.+)$/)?.[1] || runId
  return {value: runId, label: [date, group, workflow, settings, count, suffix && `#${suffix}`].filter(Boolean).join(' | '),
    shortLabel: [date, group, workflow, settings, suffix && `#${suffix}`].filter(Boolean).join(' | '), title: [group, workflow, settings, period, rawDate, runId].filter(Boolean).join(' | ')}
}

export function sortRunsByCreatedAt(runs: any[]) {
  return [...runs].sort((a, b) => (Date.parse(b.created_at) || 0) - (Date.parse(a.created_at) || 0) || String(a.run_id).localeCompare(String(b.run_id)))
}

export function unlistedRunLabel({ runId, language, detailMatches, overviewMatches, detailSummary, overviewSummary, pending }: {
  runId: string; language: Language; detailMatches: boolean; overviewMatches: boolean;
  detailSummary: any; overviewSummary: any; pending: boolean
}) {
  const summaries = [detailMatches ? detailSummary : null, overviewMatches ? overviewSummary : null].filter(Boolean)
  const label = summaries.map((item: any) => String(item.display_label || item.name || '').trim()).find(Boolean)
  const date = runId.match(/^(\d{4})(\d{2})(\d{2})_/)
  if (label) return runNavigationOption({run_id:runId, created_at:date ? `${date[1]}-${date[2]}-${date[3]}` : '', strategy_summary: {...summaries.find((item: any) => item.display_label || item.name), display_label:label}}, language).shortLabel
  const saved = summaries.find((item: any) => typeof item.strategy_id === 'string' && item.strategy_id.trim())
  const fallback = saved ? [saved.asset_label, saved.strategy_id].filter(Boolean).join(' · ') : pending ? (language === 'zh-Hant' ? '載入結果名稱…' : 'Loading result name…') : (language === 'zh-Hant' ? '結果名稱未提供' : 'Result name unavailable')
  return runNavigationOption({run_id:runId, created_at:date ? `${date[1]}-${date[2]}-${date[3]}` : '', strategy_summary:{...saved,display_label:fallback}}, language).shortLabel
}

export function candidateDisplayOptions(rows: any[], summary: any, language: Language) {
  const name = typeof summary?.display_label === 'string' ? summary.display_label.trim() : ''
  const options = rows.map((row: any) => {
    const value = row.backtest_id
    const fallback = row.label && row.label!==value ? row.label : name || (language==='zh-Hant'?'已保存候選':'Saved candidate')
    const combo = row.semantic_combo
    const fields = row.semantic_fields
    const keys = combo && typeof combo === 'object' && !Array.isArray(combo) ? Object.keys(combo).sort() : []
    const complete = keys.length > 0 && Array.isArray(fields)
      && (fields.length === 0 || (fields.length === keys.length
        && new Set(fields).size === keys.length && fields.every((key: any) => keys.includes(key))))
      && keys.every(key => ['string','number','boolean'].includes(typeof combo[key]) && (typeof combo[key] !== 'number' || Number.isFinite(combo[key])))
    const fixed = rows.length === 1 && typeof value === 'string' && /^[^:]+:[^:]+:fixed$/.test(value)
      && keys.length === 0 && Array.isArray(fields) && fields.length === 0 && name
    return { value, label: complete ? keys.map(key => `${key}=${String(combo[key])}`).join(' · ')
      : fixed ? `${name} · ${language === 'zh-Hant' ? '固定候選' : 'Fixed candidate'}` : fallback, title: value }
  })
  const counts = new Map<string,number>()
  for (const option of options) counts.set(option.label,(counts.get(option.label)||0)+1)
  return options.map((option,index) => counts.get(option.label)! > 1 ? {...option,label:`${option.label} · #${index+1}`} : option)
}

function MetricsSelectionLoading({ runId, language }: { runId: string; language: Language }) {
  const fetching = useIsFetching({ predicate: ({ queryKey }) =>
    queryKey[1] === runId && queryKey[0] !== 'selected-replay-batch',
  })
  return fetching ? <span className="inline-loading metrics-selector-loading" role="status">{language === 'zh-Hant' ? '載入中…' : 'Loading…'}</span> : null
}

function MetricsLayout({ children }: PropsWithChildren) {
  const navigate = useNavigate()
  const pathname = useRouterState({ select: (state) => state.location.pathname })
  const isOverview = pathname === '/metrics'
  useEffect(() => {
    if (memberEmbed || !isOverview || !window.matchMedia('(min-width: 1201px)').matches) return
    const root = document.documentElement
    if (root.hasAttribute('data-overview-font-ready')) return
    const displayFont = '700 1em "Shippori Mincho"'
    if (document.fonts.check(displayFont, 'lo2cin4bt')) {
      root.setAttribute('data-overview-font-ready', '')
      return
    }

    // Use the already active UI font for the first paint before decoding the display face.
    let loadFrame = 0
    const paintFrame = requestAnimationFrame(() => {
      loadFrame = requestAnimationFrame(() => {
        void document.fonts.load(displayFont, 'lo2cin4bt').then(() => {
          root.setAttribute('data-overview-font-ready', '')
        }).catch(() => { /* Keep the UI font if the local display font cannot load. */ })
      })
    })
    return () => {
      cancelAnimationFrame(paintFrame)
      cancelAnimationFrame(loadFrame)
    }
  }, [isOverview])
  const search = useRouterState({ select: (state) => state.location.search }) as Record<string, string | undefined>
  const runId = useAppStore((state) => state.selectedMetricsRunId)
  const setSelectedMetricsRunId = useAppStore((state) => state.setSelectedMetricsRunId)
  const backtestId = useAppStore((state) => state.selectedBacktestId)
  const setSelectedBacktestId = useAppStore((state) => state.setSelectedBacktestId)
  const shareMosaicMode = useAppStore((state) => state.shareMosaicMode)
  const captureMosaicMode = search.captureMosaic === '1'
  const screenshotCaptureMode = search.captureScreenshot === '1'
  const language = useAppStore((state) => state.language)
  const t = useCopy(language)
  const requestedRunId = search.runId || ''
  const isBacktestsPage = pathname === '/metrics/backtests'
  const needsLatestRun = isBacktestsPage && !requestedRunId && !search.backtestId
  const [runSelectorOpened, setRunSelectorOpened] = useState(false)
  const runsQuery = useQuery({
    queryKey: ['metrics-runs'],
    queryFn: api.metricsRuns,
    enabled: runSelectorOpened || needsLatestRun,
    staleTime: 60000,
  })
  const availableRunIds = useMemo(
    () => (runsQuery.data || []).map((run: any) => run.run_id),
    [runsQuery.data],
  )
  const resolvedRunId = requestedRunId
  const selectedMetricsRun = (runsQuery.data || []).find((run: any) => run.run_id === resolvedRunId) || {}
  const needsHeaderForLayout = isBacktestsPage || pathname === '/metrics/parameter-matrix'
  const fullOverviewQuery = useQuery({
    queryKey: ['metrics-overview', resolvedRunId],
    queryFn: ({ signal }) => api.metricsOverview(resolvedRunId, signal),
    enabled: Boolean(resolvedRunId && pathname === '/metrics'),
    staleTime: 60000,
    gcTime: 0,
  })
  const headerQuery = useQuery({
    queryKey: ['metrics-overview', resolvedRunId, 'header'],
    queryFn: ({ signal }) => api.metricsHeader(resolvedRunId, signal),
    enabled: Boolean(resolvedRunId && needsHeaderForLayout),
    staleTime: 60000,
    gcTime: 0,
  })
  const layoutQuery = needsHeaderForLayout ? headerQuery : fullOverviewQuery
  const layoutData = layoutQuery.data?.run_id === resolvedRunId ? layoutQuery.data : undefined
  const navigationRows = useMemo(() => {
    if (needsHeaderForLayout) {
      const header = headerQuery.data?.run_id === resolvedRunId ? headerQuery.data : undefined
      return (header?.candidates || []).map(candidate => ({backtest_id: candidate.backtest_id,
        semantic_combo: candidate.parameters, semantic_fields: Object.keys(candidate.parameters)}))
    }
    return fullOverviewQuery.data?.run_id === resolvedRunId ? fullOverviewQuery.data?.rows || [] : []
  }, [needsHeaderForLayout, headerQuery.data, fullOverviewQuery.data, resolvedRunId])
  const availableBacktestIds = useMemo(
    () => navigationRows.map((row: any) => row.backtest_id),
    [navigationRows],
  )
  const searchBacktestId = typeof search.backtestId === 'string' ? search.backtestId : ''
  const resolvedBacktestId = searchBacktestId || (availableBacktestIds.includes(String(backtestId))
    ? String(backtestId)
    : availableBacktestIds[0] || '')
  const detailSummaryQuery = useQuery({
    queryKey: ['backtest-detail-summary', resolvedRunId, resolvedBacktestId],
    queryFn: ({ signal }) => api.backtestDetail(resolvedRunId, resolvedBacktestId, signal, 'summary'),
    enabled: Boolean(isBacktestsPage && resolvedRunId && resolvedBacktestId && availableBacktestIds.includes(resolvedBacktestId)),
    staleTime: 60000,
    gcTime: 0,
  })
  const detailStrategySummary = detailSummaryQuery.data?.strategy_summary || {}
  const overviewStrategySummary = layoutData?.strategy_summary || {}
  const runStrategySummary = selectedMetricsRun.strategy_summary || {}
  const overviewMatches=layoutData?.run_id===resolvedRunId
    && (!isBacktestsPage || availableBacktestIds.includes(resolvedBacktestId))
  const detailMatches=detailSummaryQuery.data?.run_id===resolvedRunId
    && detailSummaryQuery.data?.backtest_id===resolvedBacktestId
  const strategySummary = detailMatches && hasRenderableStrategySummary(detailStrategySummary)
    ? supplementStrategyRuleEvidence(detailStrategySummary,overviewMatches?overviewStrategySummary:{})
    : overviewMatches && hasRenderableStrategySummary(overviewStrategySummary)
    ? overviewStrategySummary
    : runStrategySummary
  const timeSummary = isBacktestsPage && detailMatches
    ? {...detailStrategySummary,annualization:(detailSummaryQuery.data as any)?.annualization??detailStrategySummary.annualization}
    : overviewMatches ? {...overviewStrategySummary,annualization:(layoutData as any)?.annualization??overviewStrategySummary.annualization}
    : runStrategySummary
  const strategyLoading = !overviewMatches && (runsQuery.isLoading || Boolean(resolvedRunId && !layoutData && !layoutQuery.error))

  useEffect(() => {
    if (!needsLatestRun || !runsQuery.data?.length) return
    const latestRun = sortRunsByCreatedAt(runsQuery.data)[0]
    navigate({ to: pathname, search: { ...search, runId: latestRun.run_id }, replace: true })
  }, [navigate, needsLatestRun, pathname, runsQuery.data, search])

  useEffect(() => {
    if (resolvedRunId && resolvedRunId !== runId) {
      setSelectedMetricsRunId(resolvedRunId)
    }
  }, [resolvedRunId, runId, setSelectedMetricsRunId])

  useEffect(() => {
    if (isBacktestsPage && resolvedBacktestId && resolvedBacktestId !== backtestId) {
      setSelectedBacktestId(resolvedBacktestId)
    }
  }, [backtestId, isBacktestsPage, resolvedBacktestId, setSelectedBacktestId])

  return (
    <div
      className={`page-stack metrics-cosmos metrics-compact-page ${isOverview ? 'metrics-home' : ''} ${isBacktestsPage ? 'metrics-compact-backtests' : ''} ${shareMosaicMode || captureMosaicMode ? 'share-mosaic-mode' : ''} ${screenshotCaptureMode ? 'screenshot-capture-mode' : ''}`}
      data-share-capture-root
    >
      <div className="metrics-header-shell">
        <div className="metrics-header-top">
        <div className="metrics-header-title">{t('metrics.title')}</div>
        <nav className="metrics-subnav segmented-control" aria-label={t('metrics.title')}>
          <Link
            className={`subnav-link ${pathname === '/metrics' ? 'active' : ''}`}
            to="/metrics"
            search={resolvedRunId ? { runId: resolvedRunId } : {}}
            activeOptions={{ exact: true }}
            aria-current={pathname === '/metrics' ? 'page' : undefined}
          >
            {t('metrics.overview')}
          </Link>
          <Link
            className={`subnav-link ${pathname === '/metrics/parameter-matrix' ? 'active' : ''}`}
            to="/metrics/parameter-matrix"
            search={resolvedRunId ? { runId: resolvedRunId, ...(resolvedBacktestId ? { backtestId: resolvedBacktestId } : {}) } : {}}
            activeOptions={{ exact: true }}
            aria-current={pathname === '/metrics/parameter-matrix' ? 'page' : undefined}
          >
            {t('workflow.parameterMatrix')}
          </Link>
          <Link
            className={`subnav-link ${pathname === '/metrics/backtests' ? 'active' : ''}`}
            to="/metrics/backtests"
            search={resolvedRunId ? { runId: resolvedRunId, ...(resolvedBacktestId ? { backtestId: resolvedBacktestId } : {}) } : {}}
            activeOptions={{ exact: true }}
            aria-current={isBacktestsPage ? 'page' : undefined}
          >
            {t('workflow.backtests')}
          </Link>
        </nav>
        <Suspense fallback={null}><ShareToolbar /></Suspense>
        </div>
        <div className="metrics-header-controls">
          <div className="metrics-selector-stack">
            <div className="metrics-header-field">
              <div className="metrics-header-label">{t('metrics.metricsFileSelection')}</div>
              <CustomSelect
                className="metrics-header-select"
                searchable
                searchLabel={language==='zh-Hant'?'搜尋':'Search'}
                loading={runsQuery.isFetching}
                loadingLabel={language==='zh-Hant'?'正在載入回測清單…':'Loading results…'}
                value={resolvedRunId}
                onOpen={() => setRunSelectorOpened(true)}
                placeholder={!resolvedRunId ? (language==='zh-Hant'?'請選擇回測結果':'Select a result') : (language==='zh-Hant'?'載入結果名稱…':'Loading result name…')}
                options={[...(!availableRunIds.includes(resolvedRunId) && resolvedRunId ? [{ value: resolvedRunId, label: unlistedRunLabel({runId:resolvedRunId,language,detailMatches,overviewMatches,detailSummary:detailStrategySummary,overviewSummary:overviewStrategySummary,pending:layoutQuery.isFetching || detailSummaryQuery.isFetching}) }] : []), ...sortRunsByCreatedAt(runsQuery.data || []).map((run: any) => runNavigationOption(run, language))]}
                redactValues
                mosaic={shareMosaicMode || captureMosaicMode}
                onChange={(nextRunId) => {
                  navigate({
                    to:
                      pathname === '/metrics/backtests'
                        ? '/metrics/backtests'
                        : pathname === '/metrics/parameter-matrix'
                        ? '/metrics/parameter-matrix'
                        : '/metrics',
                    search: { runId: nextRunId },
                  })
                }}
              />
              {(runSelectorOpened || isBacktestsPage) && <MetricsSelectionLoading runId={resolvedRunId} language={language} />}
            </div>
            {isBacktestsPage && resolvedRunId ? (
              <div className="metrics-header-field">
                <div className="metrics-header-label">{t('metrics.backtestSelection')}</div>
                <CustomSelect
                  className="metrics-header-select"
                  value={resolvedBacktestId}
                  placeholder={language==='zh-Hant'?'載入候選名稱…':'Loading candidate name…'}
                  options={[...(!availableBacktestIds.includes(resolvedBacktestId) && resolvedBacktestId ? [{ value: resolvedBacktestId, label: language==='zh-Hant'?'載入候選名稱…':'Loading candidate name…' }] : []), ...candidateDisplayOptions(navigationRows, overviewStrategySummary, language)]}
                  redactValues
                  mosaic={shareMosaicMode || captureMosaicMode}
                  onChange={(nextBacktestId) => {
                    navigate({
                      to: '/metrics/backtests',
                      search: { runId: resolvedRunId, backtestId: nextBacktestId },
                    })
                  }}
                />
              </div>
            ) : null}
            <StrategyRulesPanel summary={strategySummary} timeSummary={timeSummary} loading={strategyLoading} collapsible includeTime />
          </div>
        </div>
      </div>
      {children}
    </div>
  )
}

function RouterView() {
  const pathname = useRouterState({ select: (state) => state.location.pathname })
  const navigate = useNavigate()
  useEffect(() => {
    if (memberEmbed || typeof EventSource === 'undefined') return
    const stream = new EventSource('/api/app/ui/events')
    const onFocus = (event: MessageEvent) => {
      try {
        const data = JSON.parse(String(event.data || '{}'))
        if (typeof data?.path === 'string' && data.path.startsWith('/')) {
          navigate({ to: data.path, search: data.search && typeof data.search === 'object' ? data.search : undefined })
        }
      } catch {
        // Ignore malformed SSE frames.
      }
    }
    stream.addEventListener('focus', onFocus as EventListener)
    return () => {
      stream.removeEventListener('focus', onFocus as EventListener)
      stream.close()
    }
  }, [navigate])
  const route = pathname === '/'
    ? lazyPage(<CommandCenterPage />)
    : pathname === '/run-center'
    ? lazyPage(<RunCenterPage />)
    : pathname === '/wfa'
    ? lazyPage(<WFAPage />)
    : pathname === '/compositions'
    ? lazyPage(<CompositionPage />)
    : pathname === '/factors'
    ? lazyPage(<FactorResearchPage />)
    : pathname === '/metrics'
    ? lazyPage(<MetricsOverviewPage />)
    : pathname === '/metrics/parameter-matrix'
    ? lazyPage(<ParameterMatrixPage />)
    : pathname === '/metrics/backtests'
    ? lazyPage(<BacktestsPage />)
    : null

  const content = pathname.startsWith('/metrics') && route
    ? <MetricsLayout>{route}</MetricsLayout>
    : route

  return <AppShell>{content}</AppShell>
}

export function RouterProvider() {
  return (
    <BrowserRouter>
      <RouterView />
    </BrowserRouter>
  )
}
