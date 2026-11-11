import { lazy, Suspense, useEffect, useMemo, useState } from 'react'
import type { PropsWithChildren } from 'react'
import { useQuery } from '@tanstack/react-query'

import { api } from './api'
import { AppShell } from './components/AppShell'
import { CustomSelect } from './components/CustomSelect'
import { ShareToolbar } from './components/ShareToolbar'
import {supplementStrategyRuleEvidence} from './strategyPresentation'

import { StrategyRulesPanel, hasRenderableStrategySummary } from './components/StrategyRulesPanel'
import { Language, useCopy } from './i18n'
import { BrowserRouter, Link, useNavigate, useRouterState } from './routing'
import { useAppStore } from './store'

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

function RouteFallback() {
  const language=useAppStore(state=>state.language)
  return <div className="page-loading">{language==='zh-Hant'?'載入頁面中…':'Loading page...'}</div>
}

function lazyPage(element: JSX.Element) {
  return <Suspense fallback={<RouteFallback />}>{element}</Suspense>
}

function formatTitleToken(value: string) {
  return value.replace(/_/g, ' ').replace(/\b\w/g, (char) => char.toUpperCase())
}

function displayDateToken(value: string) {
  return /^(\d{4})(\d{2})(\d{2})$/.test(value)
    ? value.replace(/^(\d{4})(\d{2})(\d{2})$/, '$1-$2-$3')
    : value
}

function displayFactorToken(value: string, language: Language) {
  const normalized = value.trim().toUpperCase()
  if (normalized === 'PRICE') return language === 'zh-Hant' ? '價格' : 'Price'
  return normalized.replace(/-/g, ' + ')
}

function displayAssetToken(value: string, language: Language) {
  const normalized = value.trim().toUpperCase()
  if (['LOCAL', 'DATASET', 'ASSET'].includes(normalized)) return language === 'zh-Hant' ? '資料集' : 'Dataset'
  return value
}

function displayModeToken(value: string, language: Language) {
  const normalized = value.trim().toLowerCase()
  if (normalized === 'windows') return language === 'zh-Hant' ? '前向分析視窗' : 'Rolling Windows'
  if (normalized === 'matrix') return language === 'zh-Hant' ? '參數矩陣' : 'Parameter Matrix'
  if (normalized === 'single') return language === 'zh-Hant' ? '單次回測' : 'Single Backtest'
  if (normalized === 'summary') return language === 'zh-Hant' ? '摘要' : 'Summary'
  return formatTitleToken(value)
}

function basename(value: string) {
  return String(value || '').split(/[\\/]/).filter(Boolean).pop() || ''
}

function runShortId(run: any, rawLabel?: string) {
  const runId = String(run?.run_id || '').trim()
  const fromRunId = runId.includes('_') ? runId.split('_', 2)[1] : runId
  if (fromRunId) return fromRunId.slice(0, 6)
  const fromLabel = String(rawLabel || '').match(/\b(?:batch|run)\s+([a-z0-9]{6,})\b/i)?.[1]
  return fromLabel ? fromLabel.slice(0, 6) : ''
}

function labelFromStructuredName(rawLabel: string, run: any, language: Language) {
  const clean = basename(rawLabel)
    .replace(/\.(user\.)?json$/i, '')
    .replace(/\.parquet$/i, '')
    .replace(/\s+-\s+(?:batch|run)\s+[a-z0-9]+$/i, '')
  const parts = clean.split('_').filter(Boolean)
  const modeIndex = parts.findIndex((part, index) =>
    index >= 4 && ['windows', 'matrix', 'single', 'summary'].includes(part.toLowerCase()),
  )
  if (!parts.length || modeIndex < 0 || !/^\d{8}$/.test(parts[1] || '')) return ''
  const workflow = parts[0].toLowerCase() === 'wfa'
    ? language === 'zh-Hant' ? '前向分析 (WFA)' : 'Walk-Forward'
    : parts[0].toLowerCase() === 'backtest'
    ? language === 'zh-Hant' ? '回測' : 'Backtest'
    : formatTitleToken(parts[0])
  const runId = runShortId(run, rawLabel)
  return [
    workflow,
    displayDateToken(parts[1]),
    displayAssetToken(parts[2], language),
    displayFactorToken(parts[3] || '', language),
    displayModeToken(parts[modeIndex], language),
    runId ? `${language === 'zh-Hant' ? '執行' : 'run'} ${runId}` : '',
  ]
    .filter(Boolean)
    .join(' | ')
}

function formatRunLabel(run: any, language: Language) {
  const identity = run?.identity || {}
  const identityDate = String(identity.date || '').trim()
  const identityAsset = String(identity.asset || '').trim()
  if (identityDate && identityAsset) {
    const concept = String(
      identity.concept_display || identity.strategy_display || identity.factor_display || '',
    ).trim()
    const mode = displayModeToken(String(identity.mode || ''), language)
    const runId = runShortId(run)
    return [
      displayDateToken(identityDate),
      displayAssetToken(identityAsset, language),
      concept,
      mode,
      runId ? `run ${runId}` : '',
    ]
      .filter(Boolean)
      .join(' | ')
  }
  const display = String(run?.display_label || '').trim()
  const filename = String(run?.config_filename || '').replace(/\.json$/i, '').trim()
  const runIdText = String(run?.run_id || '').trim()
  for (const label of [display, filename]) {
    if (!label || label===runIdText || /^\d{8}_[a-f0-9]+$/i.test(label)) continue
    const structuredLabel = labelFromStructuredName(label, run, language)
    if (structuredLabel) return structuredLabel
    if (!/\b(?:ma-cross|hold-reset|threshold-hold-reset|batch)\b/i.test(label)) return label
  }
  return language==='zh-Hant'?'結果名稱未提供':'Result name unavailable'
}

function runNavigationOption(run: any, language: Language) {
  const summary = run?.strategy_summary || {}
  const group = String(summary.display_label || '').trim()
    || [summary.asset_label, String(summary.strategy_profile_id || '').replace(/_/g, ' ')].filter(Boolean).join(' · ')
    || (language==='zh-Hant'?'結果名稱未提供':'Result name unavailable')
  const candidates = Array.isArray(run?.navigation_candidates) ? run.navigation_candidates : []
  const singleParams = candidates.length === 1 && candidates[0]?.parameters && typeof candidates[0].parameters === 'object'
    ? Object.entries(candidates[0].parameters).map(([key, value]) => `${key}=${String(value)}`).join(' · ') : ''
  const domains = summary.parameter_domains && typeof summary.parameter_domains === 'object' ? summary.parameter_domains : {}
  const domainLabel = Object.entries(domains).map(([key, raw]: [string, any]) => {
    if (Array.isArray(raw)) return `${key}: ${raw.join(', ')}`
    if (raw && Array.isArray(raw.values)) return `${key}: ${raw.values.join(', ')}`
    if (raw && raw.start !== undefined && raw.end !== undefined) return `${key}: ${raw.start}–${raw.end}${raw.step !== undefined ? ` / ${raw.step}` : ''}`
    return key
  }).join(' · ')
  const settings = singleParams || domainLabel || (language==='zh-Hant'?'固定配置':'Fixed configuration')
  const rawDate = String(run?.created_at || '').trim()
  const match = rawDate.match(/^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2})/)
  const date = match ? `${match[1]} ${match[2]}` : rawDate.slice(0, 10)
  const count = language==='zh-Hant' ? `${candidates.length}組` : `${candidates.length} candidates`
  const period = summary.start_date && summary.end_date ? `${summary.start_date} – ${summary.end_date}` : ''
  return {value: String(run.run_id), group, label: [count, settings, period, date].filter(Boolean).join(' | '),
    shortLabel: [group, count, date].filter(Boolean).join(' | '), title: [group, settings, period, rawDate, run.run_id].filter(Boolean).join(' | ')}
}

export function unlistedRunLabel({ runId, language, detailMatches, overviewMatches, detailSummary, overviewSummary, pending }: {
  runId: string; language: Language; detailMatches: boolean; overviewMatches: boolean;
  detailSummary: any; overviewSummary: any; pending: boolean
}) {
  const summaries = [detailMatches ? detailSummary : null, overviewMatches ? overviewSummary : null].filter(Boolean)
  const label = summaries.map((item: any) => String(item.display_label || item.name || '').trim()).find(Boolean)
  if (label) return formatRunLabel({ run_id: runId, display_label: label }, language)
  const saved = summaries.find((item: any) => typeof item.strategy_id === 'string' && item.strategy_id.trim())
  if (saved) return [String(saved.asset_label || '').trim(), saved.strategy_id.trim(), `run ${runShortId({run_id: runId})}`].filter(Boolean).join(' | ')
  return pending ? (language === 'zh-Hant' ? '載入結果名稱…' : 'Loading result name…') : (language === 'zh-Hant' ? '結果名稱未提供' : 'Result name unavailable')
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

function MetricsLayout({ children }: PropsWithChildren) {
  const navigate = useNavigate()
  const pathname = useRouterState({ select: (state) => state.location.pathname })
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
  const requestedRunId = pathname === '/metrics' ? search.runId || '' : search.runId || runId || ''
  const [runSelectorOpened, setRunSelectorOpened] = useState(false)
  const deferRunList = pathname === '/metrics' || (pathname === '/metrics/parameter-matrix' && Boolean(requestedRunId))
    || (pathname === '/metrics/backtests' && Boolean(search.runId))
  const runsQuery = useQuery({
    queryKey: ['metrics-runs'],
    queryFn: api.metricsRuns,
    enabled: !deferRunList || runSelectorOpened,
    staleTime: 60000,
  })
  const availableRunIds = useMemo(
    () => (runsQuery.data || []).map((run: any) => run.run_id),
    [runsQuery.data],
  )
  const resolvedRunId = pathname === '/metrics' ? (search.runId || '') : search.runId || (pathname === '/metrics/parameter-matrix' && requestedRunId
    ? String(requestedRunId)
    : availableRunIds.includes(String(requestedRunId)) ? String(requestedRunId) : runsQuery.data?.[0]?.run_id || '')
  const selectedMetricsRun = (runsQuery.data || []).find((run: any) => run.run_id === resolvedRunId) || {}
  const isBacktestsPage = pathname === '/metrics/backtests'
  const compactMetricsPage = pathname === '/metrics' || isBacktestsPage
  const needsHeaderForLayout = isBacktestsPage || pathname === '/metrics/parameter-matrix'
  const fullOverviewQuery = useQuery({
    queryKey: ['metrics-overview', resolvedRunId],
    queryFn: ({ signal }) => api.metricsOverview(resolvedRunId, signal),
    enabled: Boolean(resolvedRunId && pathname === '/metrics'),
    staleTime: 60000,
  })
  const headerQuery = useQuery({
    queryKey: ['metrics-overview', resolvedRunId, 'header'],
    queryFn: ({ signal }) => api.metricsHeader(resolvedRunId, signal),
    enabled: Boolean(resolvedRunId && needsHeaderForLayout),
    staleTime: 60000,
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
    queryKey: ['backtest-detail', resolvedRunId, resolvedBacktestId],
    queryFn: ({ signal }) => api.backtestDetail(resolvedRunId, resolvedBacktestId, signal),
    enabled: Boolean(isBacktestsPage && resolvedRunId && resolvedBacktestId && availableBacktestIds.includes(resolvedBacktestId)),
    staleTime: 60000,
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
      className={`page-stack metrics-cosmos ${compactMetricsPage ? 'metrics-compact-page' : ''} ${isBacktestsPage ? 'metrics-compact-backtests' : ''} ${shareMosaicMode || captureMosaicMode ? 'share-mosaic-mode' : ''} ${screenshotCaptureMode ? 'screenshot-capture-mode' : ''}`}
      data-share-capture-root
    >
      <div className="metrics-header-shell">
        <div className="metrics-header-top">
        <div className="metrics-header-title">{t('metrics.title')}</div>
        <ShareToolbar />
        <div className="metrics-subnav">
          <Link
            className={`subnav-link ${pathname === '/metrics' ? 'active' : ''}`}
            to="/metrics"
            search={resolvedRunId ? { runId: resolvedRunId } : {}}
            activeOptions={{ exact: true }}
          >
            {t('metrics.overview')}
          </Link>
          <Link
            className={`subnav-link ${pathname === '/metrics/parameter-matrix' ? 'active' : ''}`}
            to="/metrics/parameter-matrix"
            search={resolvedRunId ? { runId: resolvedRunId, ...(resolvedBacktestId ? { backtestId: resolvedBacktestId } : {}) } : {}}
            activeOptions={{ exact: true }}
          >
            {t('workflow.parameterMatrix')}
          </Link>
          <Link
            className={`subnav-link ${pathname === '/metrics/backtests' ? 'active' : ''}`}
            to="/metrics/backtests"
            search={resolvedRunId ? { runId: resolvedRunId, ...(resolvedBacktestId ? { backtestId: resolvedBacktestId } : {}) } : {}}
            activeOptions={{ exact: true }}
          >
            {t('workflow.backtests')}
          </Link>
        </div>
        </div>
        <div className="metrics-header-controls">
          <div className="metrics-selector-stack">
            <div className="metrics-header-field">
              <div className="metrics-header-label">{t('metrics.metricsFileSelection')}</div>
              <div className="metrics-name-rules" style={{display:'flex',flexWrap:'wrap',gap:12,alignItems:'center'}}><div style={{flex:'1 1 20rem',minWidth:0}}><CustomSelect
                className="metrics-header-select"
                wrapLabel
                searchable
                searchLabel={language==='zh-Hant'?'搜尋':'Search'}
                value={resolvedRunId}
                onOpen={() => setRunSelectorOpened(true)}
                placeholder={!resolvedRunId && pathname === '/metrics' ? (language==='zh-Hant'?'請選擇回測結果':'Select a result') : (language==='zh-Hant'?'載入結果名稱…':'Loading result name…')}
                options={[...(!availableRunIds.includes(resolvedRunId) && resolvedRunId ? [{ value: resolvedRunId, label: unlistedRunLabel({runId:resolvedRunId,language,detailMatches,overviewMatches,detailSummary:detailStrategySummary,overviewSummary:overviewStrategySummary,pending:layoutQuery.isFetching || detailSummaryQuery.isFetching}) }] : []), ...(runsQuery.data || []).map((run: any) => runNavigationOption(run, language)).sort((a, b) => a.group.localeCompare(b.group))]}
                redactValues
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
              /></div>{!compactMetricsPage && <div style={{flex:'1 1 100%',minWidth:0}}><StrategyRulesPanel summary={strategySummary} timeSummary={timeSummary} loading={strategyLoading} collapsible includeTime /></div>}</div>
            </div>
            {isBacktestsPage ? (
              <div className="metrics-header-field">
                <div className="metrics-header-label">{t('metrics.backtestSelection')}</div>
                <div className="metrics-name-rules" style={{display:'flex',flexWrap:'wrap',gap:12,alignItems:'center'}}><div style={{flex:'1 1 20rem',minWidth:0}}><CustomSelect
                  className="metrics-header-select"
                  value={resolvedBacktestId}
                  placeholder={language==='zh-Hant'?'載入候選名稱…':'Loading candidate name…'}
                  options={[...(!availableBacktestIds.includes(resolvedBacktestId) && resolvedBacktestId ? [{ value: resolvedBacktestId, label: language==='zh-Hant'?'載入候選名稱…':'Loading candidate name…' }] : []), ...candidateDisplayOptions(navigationRows, overviewStrategySummary, language)]}
                  redactValues
                  onChange={(nextBacktestId) => {
                    navigate({
                      to: '/metrics/backtests',
                      search: { runId: resolvedRunId, backtestId: nextBacktestId },
                    })
                  }}
                /></div></div>
              </div>
            ) : null}
            {compactMetricsPage && <StrategyRulesPanel summary={strategySummary} timeSummary={timeSummary} loading={strategyLoading} collapsible includeTime />}
          </div>
        </div>
      </div>
      {children}
    </div>
  )
}

function RouterView() {
  const pathname = useRouterState({ select: (state) => state.location.pathname })
  const route = pathname === '/'
    ? lazyPage(<CommandCenterPage />)
    : pathname === '/run-center'
    ? lazyPage(<RunCenterPage />)
    : pathname === '/wfa'
    ? lazyPage(<WFAPage />)
    : pathname === '/compositions'
    ? lazyPage(<CompositionPage />)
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
