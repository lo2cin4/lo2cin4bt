import { Fragment, useEffect, useMemo, useState } from 'react'
import { Link, useNavigate, useRouterState } from '../routing'
import { useQuery } from '@tanstack/react-query'

import { api } from '../api'
import { escapePlotlyText } from '../frontendTruth.js'
import { makeChartLayout, plotConfig } from '../chartTheme'
import { Language, useCopy } from '../i18n'
import { CustomSelect } from '../components/CustomSelect'
import { InfoHint } from '../components/InfoHint'
import { Plot, preloadPlotly } from '../components/LazyPlot'
import { MissingState } from '../components/MissingState'
import { SectionCard } from '../components/SectionCard'
import { StrategyRulesPanel } from '../components/StrategyRulesPanel'
import { useAppStore } from '../store'
import {
  candidateFilterLabel,
  parameterLabel,
  reviewReasonLabel as controlledReviewReasonLabel,
  selectionEvidenceLabel as controlledSelectionEvidenceLabel,
  uiText,
  windowSizingLabel as controlledWindowSizingLabel,
} from '../uiVocabulary'

type WfaRow = {
  window_id: number
  objective?: string | null
  semantic_combo: Record<string, unknown>
  is_sharpe?: number | null
  is_calmar?: number | null
  oos_sharpe?: number | null
  oos_calmar?: number | null
  oos_total_return?: number | null
  oos_profit_factor?: number | null
  oos_win_rate?: number | null
  oos_max_drawdown?: number | null
  oos_closed_trade_count?: number | null
  oos_winning_trade_count?: number | null
  accepted?: boolean | null
  review_status?: string | null
  test_start_date?: string | null
  test_end_date?: string | null
  train_start_date?: string | null
  train_end_date?: string | null
  selection_evidence?: string | null
  selection_source?: string | null
  selection_rank?: number | null
  selection_metric?: string | number | null
  candidate_count?: number | null
  rankable_count?: number | null
  wfa_row_type?: string | null
  linked_backtest?: { run_id: string; backtest_id: string } | null
  oos_portfolio?: WfaPortfolioSnapshot | null
  oos_rebalance_count?: number | null
  oos_avg_exposure?: number | null
  oos_avg_holdings?: number | null
  oos_total_turnover?: number | null
  oos_cost_drag?: number | null
  is_risk_gate_event_count?: number | null
  oos_risk_gate_event_count?: number | null
  oos_risk_gate_summary?: Record<string, unknown> | null
}

type WfaPortfolioWeight = {
  asset: string
  avg_weight?: number | null
  last_weight?: number | null
  active_days?: number | null
}

type WfaPortfolioContribution = {
  asset: string
  return_contribution?: number | null
  avg_weight?: number | null
}

type WfaPortfolioSnapshot = {
  asset_count?: number | null
  allocation?: WfaPortfolioWeight[]
  contribution?: WfaPortfolioContribution[]
  active_rebalance_count?: number | null
  checkpoint_count?: number | null
  avg_exposure?: number | null
  avg_holdings?: number | null
  total_turnover?: number | null
  cost_drag?: number | null
  risk_gate_event_count?: number | null
  risk_gate_summary?: Record<string, unknown> | null
}

type WfaPortfolioWindowSummary = {
  is_portfolio_wfa?: boolean
  allocation_by_window?: Array<{
    window_id: number
    semantic_combo?: Record<string, unknown>
    test_start_date?: string | null
    test_end_date?: string | null
    avg_exposure?: number | null
    avg_holdings?: number | null
    active_rebalance_count?: number | null
    risk_gate_event_count?: number | null
    weights: WfaPortfolioWeight[]
  }>
  contribution_by_window?: Array<{
    window_id: number
    semantic_combo?: Record<string, unknown>
    test_start_date?: string | null
    test_end_date?: string | null
    contributions: WfaPortfolioContribution[]
  }>
  asset_summary?: Array<{
    asset: string
    mean_avg_weight?: number | null
    mean_last_weight?: number | null
    active_windows?: number | null
    return_contribution?: number | null
  }>
}

type WfaComboGroup = {
  combo_key: string
  label: string
  params: Record<string, unknown>
  representative_type?: string
  source?: string
  cluster_id?: number | null
  cluster_size?: number | null
  local_plateau_score?: number | null
  candidate_key?: string
  wfa_pack_inclusion_reason?: string
  mean_is_sharpe?: number | null
  mean_is_calmar?: number | null
  mean_oos_sharpe?: number | null
  mean_oos_calmar?: number | null
  oos_is_ratio?: number | null
  trade_count?: number | null
  selection_evidence?: string | null
  selected_window_count?: number | null
  robust_score?: number | null
  accepted?: boolean
  acceptance_reasons?: string[]
  rows: WfaRow[]
}

function parameterSetKey(combo?: Record<string, unknown>) {
  return combo && Object.keys(combo).length
    ? JSON.stringify(Object.keys(combo).sort().map(key => [key, combo[key]]))
    : null
}

function comboLabel(combo: Record<string, unknown>, language: Language) {
  const keys = Object.keys(combo || {}).sort()
  if (!keys.length) return uiText(language, 'not_recorded')
  return keys.map((key) => `${key}=${String(combo[key])}`).join(' | ')
}

function mean(values: Array<number | null | undefined>) {
  const numeric = values.filter((value): value is number => typeof value === 'number' && Number.isFinite(value))
  if (!numeric.length) return null
  return numeric.reduce((sum, value) => sum + value, 0) / numeric.length
}

function median(values: Array<number | null | undefined>) {
  const numeric = values.filter((value): value is number => typeof value === 'number' && Number.isFinite(value)).sort((left, right) => left - right)
  if (!numeric.length) return null
  const middle = Math.floor(numeric.length / 2)
  return numeric.length % 2 ? numeric[middle] : (numeric[middle - 1] + numeric[middle]) / 2
}

function formatMetric(value: number | null | undefined, digits = 2) {
  return typeof value === 'number' && Number.isFinite(value) ? value.toFixed(digits) : '-'
}

function formatPercent(value: number | null | undefined) {
  return typeof value === 'number' && Number.isFinite(value) ? `${Math.round(value * 100)}%` : '-'
}

function formatPercentPrecise(value: number | null | undefined, digits = 1) {
  return typeof value === 'number' && Number.isFinite(value) ? `${(value * 100).toFixed(digits)}%` : '-'
}

function ratio(left: number | null | undefined, right: number | null | undefined) {
  if (typeof left !== 'number' || typeof right !== 'number' || !Number.isFinite(left) || !Number.isFinite(right) || left <= 0 || right <= 0) return null
  return left / right
}

function reviewReasonLabel(reason: string, language: Language) {
  const label = controlledReviewReasonLabel(reason, language)
  return language === 'zh-Hant' ? label.replace(/IS active rebalance/ig, '訓練期有效調整').replace(/IS exposure ratio/ig, '訓練期持倉比例').replace(/\bIS\b/g, '訓練期') : label
}

function selectionEvidenceLabel(value: string | null | undefined, language: Language) {
  return controlledSelectionEvidenceLabel(value, language)
}

function formatLabel(value: string) {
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
  return parameterLabel(value, language)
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
    : formatLabel(parts[0])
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

function displayWfaRunLabel(run: any, language: Language) {
  const selectorLabel = String(run?.selector_label || '').trim()
  const displayLabel = String(run?.display_label || '').trim()
  for (const label of [displayLabel, selectorLabel]) {
    if (!label) continue
    const structuredLabel = labelFromStructuredName(label, run, language)
    if (structuredLabel) return structuredLabel
    if (!/\b(?:ma-cross|hold-reset|threshold-hold-reset|batch)\b/i.test(label)) return label
  }
  const base = String(run?.primary_artifact_name || run?.config_filename || run?.run_id || '').trim()
    .replace(/\.user\.json$/i, '')
    .replace(/\.json$/i, '')
    .replace(/\.parquet$/i, '')
  const structuredLabel = labelFromStructuredName(base, run, language)
  if (structuredLabel) return structuredLabel
  const suffix = runShortId(run, base)
  return suffix ? `${base} | ${language === 'zh-Hant' ? '執行' : 'run'} ${suffix}` : base
}

function basename(path: unknown) {
  return String(path || '').split(/[\\/]/).filter(Boolean).pop() || ''
}

export function WFAPage() {
  const navigate = useNavigate()
  const search = useRouterState({
    select: (state) => state.location.search,
  }) as Record<string, string | undefined>
  const mosaic = useAppStore((state) => state.shareMosaicMode) || search.captureMosaic === '1'
  const setMosaic = useAppStore((state) => state.setShareMosaicMode)
  const selectedWfaRunId = useAppStore((state) => state.selectedWfaRunId)
  const setSelectedWfaRunId = useAppStore((state) => state.setSelectedWfaRunId)
  const language = useAppStore((state) => state.language)
  const t = useCopy(language)
  const wf = (zh: string, en: string) => (language === 'zh-Hant' ? zh : en)
  const runsQuery = useQuery({
    queryKey: ['wfa-runs'],
    queryFn: api.wfaRuns,
    staleTime: 60_000,
  })
  const [selectedMetricFamily, setSelectedMetricFamily] = useState<'sharpe' | 'calmar'>('sharpe')
  const [expandedComboKeys, setExpandedComboKeys] = useState<string[]>([])

  const runId = search.runId || ''
  useEffect(() => {
    if (runId) preloadPlotly()
  }, [runId])
  const availableRunIds = useMemo(
    () => (runsQuery.data || []).map((run: any) => run.run_id),
    [runsQuery.data],
  )
  const hasResolvedRun = Boolean(runId && availableRunIds.includes(String(runId)))
  const query = useQuery({
    queryKey: ['wfa-dashboard', runId],
    queryFn: ({ signal }) => api.wfaDashboard(runId, signal),
    enabled: hasResolvedRun,
    staleTime: 60_000,
    gcTime: 60_000,
  })
  const isReadmeDemoPayload = query.data?.schema_version === 'readme-demo'
  const rows = Array.isArray(query.data?.rows) ? (query.data.rows as WfaRow[]) : []
  const strategySummary = query.data?.strategy_summary || {}
  const batchMetadata = (query.data?.batch_metadata || {}) as Record<string, any>
  const windowingMetadata = (batchMetadata.windowing || {}) as Record<string, any>
  const selectionConstraintsMetadata = (batchMetadata.selection_constraints || {}) as Record<string, any>
  const portfolioSummary = (query.data?.portfolio_window_summary || {}) as WfaPortfolioWindowSummary
  const portfolioAllocationWindows = Array.isArray(portfolioSummary.allocation_by_window) ? portfolioSummary.allocation_by_window : []
  const portfolioContributionWindows = Array.isArray(portfolioSummary.contribution_by_window) ? portfolioSummary.contribution_by_window : []
  const portfolioAssetSummary = Array.isArray(portfolioSummary.asset_summary) ? portfolioSummary.asset_summary : []
  const portfolioAssets = Array.from(
    new Set(
      portfolioAllocationWindows.flatMap((window) =>
        Array.isArray(window.weights) ? window.weights.map((item) => String(item.asset || '')).filter(Boolean) : [],
      ),
    ),
  ).sort()
  const assetNames = Array.from(new Set([...portfolioAssets, ...portfolioAssetSummary.map(item => item.asset), ...portfolioContributionWindows.flatMap(window => (window.contributions || []).map(item => item.asset))])).sort()
  const assetLabel = (asset: string) => mosaic ? `Asset ${assetNames.indexOf(asset) + 1}` : asset
  const showPortfolioPanels = Boolean(portfolioSummary.is_portfolio_wfa && portfolioAllocationWindows.length && portfolioAssets.length > 1)
  const isRollingValidation = batchMetadata.workflow === 'rolling_validation'
  const legacyGridDetected = Boolean(batchMetadata.legacy_grid_detected)
  const diagnosticRowCount = Number(batchMetadata.diagnostic_row_count || 0)
  const trainingDiagnostics: any[] = Array.isArray((query.data as any)?.diagnostic_rows) ? (query.data as any).diagnostic_rows : []
  const windowSizingSource = String(windowingMetadata.sizing_source || windowingMetadata.size_mode || 'unknown')
  const windowingMetadataSource = String(windowingMetadata.metadata_source || '')
  const selectionMetadataSource = String(selectionConstraintsMetadata.metadata_source || '')
  const isInferredLegacyWindowing = windowSizingSource === 'artifact_dates' || windowingMetadataSource === 'artifact_dates'
  const isSelectionFilterUnrecorded = selectionMetadataSource === 'artifact_rows' && !selectionConstraintsMetadata.enabled
  const isAutoWindowSizing = windowSizingSource === 'auto' || windowingMetadata.size_mode === 'auto'
  const windowSizingLabel = controlledWindowSizingLabel(
    isAutoWindowSizing ? 'auto' : isInferredLegacyWindowing ? 'artifact_dates' : windowSizingSource,
    language,
  )
  const windowSizingBody = isAutoWindowSizing
    ? wf(
        `自動模式會根據總資料筆數、目標視窗數、訓練/測試(train/test)比例提示、策略最大回看期(lookback)、最低訓練長度，以及步長(step)是否有輸入來估算樣本內/樣本外(IS/OOS)長度。今次資料筆數 ${windowingMetadata.total_observations ?? '-'}，目標視窗 ${windowingMetadata.target_window_count ?? '-'}，最大回看期(lookback) ${windowingMetadata.strategy_max_lookback ?? '-' }。`,
        `Auto mode estimates IS/OOS lengths from total observations, target window count, train/test ratio hints, the strategy's largest lookback, minimum train length, and whether step size was supplied. This run has ${windowingMetadata.total_observations ?? '-'} observations, target ${windowingMetadata.target_window_count ?? '-'} windows, and max lookback ${windowingMetadata.strategy_max_lookback ?? '-'}.`,
      )
    : isInferredLegacyWindowing
      ? wf(
          '這是新版中繼資料(metadata)出現前產生的前向分析(WFA)結果。系統只能從產物(artifact)內的訓練/測試(train/test)日期推斷樣本內/樣本外(IS/OOS)長度，無法知道當時是自動模式、輸入比例，還是輸入日數。',
          'This WFA result was generated before the new metadata existed. The system can infer IS/OOS lengths from the train/test dates in the artifact, but cannot know whether the run used auto sizing, input ratios, or input sizes.',
        )
    : wf(
        '手動設定的訓練及測試長度不會自動縮小；資料不足時會顯示原因。舊結果依當時規則產生。',
        'Manual train and test lengths are not silently shortened; insufficient history is reported. Older results follow their original rules.',
      )
  const effectiveWindowText = wf(
    `樣本內(IS) ${windowingMetadata.effective_train_size ?? '-'} / 樣本外(OOS) ${windowingMetadata.effective_test_size ?? '-'} / 步長(step) ${windowingMetadata.effective_step_size ?? '-'}`,
    `IS ${windowingMetadata.effective_train_size ?? '-'} / OOS ${windowingMetadata.effective_test_size ?? '-'} / step ${windowingMetadata.effective_step_size ?? '-'}`,
  )
  const selectionConstraintsEnabled = Boolean(selectionConstraintsMetadata.enabled)
  const selectionConstraintText = candidateFilterLabel(
    selectionConstraintsEnabled ? 'enabled' : isSelectionFilterUnrecorded ? 'not_recorded' : 'disabled_by_config',
    language,
  )
  const selectionConstraintBody = selectionConstraintsEnabled
    ? wf(
        `選參數前會先檢查樣本內(IS)候選是否有足夠交易活動。門檻：有效再平衡(active rebalance) >= ${selectionConstraintsMetadata.min_is_active_rebalances ?? 0}，曝險比例(exposure ratio) >= ${formatPercentPrecise(selectionConstraintsMetadata.min_is_exposure_ratio ?? 0)}，非零回報日 >= ${selectionConstraintsMetadata.min_is_nonzero_return_days ?? 0}，最大回看期/樣本內(lookback / IS) <= ${formatPercentPrecise(selectionConstraintsMetadata.max_lookback_fraction_of_train ?? 0)}。這只使用樣本內(IS)資訊，不偷看樣本外(OOS)。`,
        `Before ranking parameters, IS candidates must show enough trading activity. Gates: active rebalances >= ${selectionConstraintsMetadata.min_is_active_rebalances ?? 0}, exposure ratio >= ${formatPercentPrecise(selectionConstraintsMetadata.min_is_exposure_ratio ?? 0)}, non-zero return days >= ${selectionConstraintsMetadata.min_is_nonzero_return_days ?? 0}, and max lookback / IS <= ${formatPercentPrecise(selectionConstraintsMetadata.max_lookback_fraction_of_train ?? 0)}. This uses IS information only and does not inspect OOS.`,
      )
    : isSelectionFilterUnrecorded
      ? wf(
          '這是新版樣本內(IS)候選篩選中繼資料(metadata)出現前產生的結果。產物(artifact)沒有記錄當時是否套用了可交易性篩選；重新執行新版前向分析(WFA)設定檔(config)後會顯示已啟用或已關閉。',
          'This result was generated before IS candidate-filter metadata existed. The artifact does not record whether a viability filter was applied; rerun the updated WFA config to show Enabled or Disabled.',
        )
    : wf(
        '目前未在樣本內(IS)排名之前篩走低活動候選；所有候選都會直接按目標指標排名。',
        'No low-activity IS candidate filter is applied before ranking; all candidates are ranked directly by the selected objective.',
      )
  const groupedCombos = useMemo(() => {
    const payloadGroups = Array.isArray(query.data?.combo_groups) ? (query.data.combo_groups as WfaComboGroup[]) : null
    if (payloadGroups?.length) {
        return payloadGroups.map((group) => ({
          comboKey: group.combo_key,
          comboLabel: group.label || comboLabel(group.params || {}, language),
          combo: group.params || {},
          representativeType: group.representative_type,
          source: group.source,
          clusterId: group.cluster_id,
          clusterSize: group.cluster_size,
          localPlateauScore: group.local_plateau_score,
          candidateKey: group.candidate_key,
          inclusionReason: group.selection_evidence || group.wfa_pack_inclusion_reason,
          selectedWindowCount: group.selected_window_count ?? group.rows?.length ?? 0,
          rows: [...(group.rows || [])].sort((left, right) => Number(left.window_id) - Number(right.window_id)),
          avg_is_sharpe: group.mean_is_sharpe ?? mean((group.rows || []).map((row) => row.is_sharpe)),
        avg_is_calmar: group.mean_is_calmar ?? mean((group.rows || []).map((row) => row.is_calmar)),
        avg_oos_sharpe: group.mean_oos_sharpe ?? mean((group.rows || []).map((row) => row.oos_sharpe)),
        avg_oos_calmar: group.mean_oos_calmar ?? mean((group.rows || []).map((row) => row.oos_calmar)),
        oos_is_ratio: group.oos_is_ratio,
        robust_score: group.robust_score,
        accepted: group.accepted,
        acceptanceReasons: group.acceptance_reasons || [],
      }))
    }
    const mapping = new Map<string, { comboKey: string; comboLabel: string; combo: Record<string, unknown>; rows: WfaRow[] }>()
    rows.forEach((row) => {
      const combo = row.semantic_combo || {}
      const comboKey = JSON.stringify(combo)
      if (!mapping.has(comboKey)) {
        mapping.set(comboKey, {
          comboKey,
          comboLabel: comboLabel(combo, language),
          combo,
          rows: [],
        })
      }
      mapping.get(comboKey)!.rows.push(row)
    })
    return Array.from(mapping.values()).map((group) => ({
      ...group,
        rows: group.rows.sort((left, right) => Number(left.window_id) - Number(right.window_id)),
        representativeType: undefined,
        source: undefined,
        clusterId: null,
        clusterSize: null,
        localPlateauScore: null,
        candidateKey: undefined,
        inclusionReason: undefined,
        selectedWindowCount: group.rows.length,
        avg_is_sharpe: mean(group.rows.map((row) => row.is_sharpe)),
      avg_is_calmar: mean(group.rows.map((row) => row.is_calmar)),
      avg_oos_sharpe: mean(group.rows.map((row) => row.oos_sharpe)),
      avg_oos_calmar: mean(group.rows.map((row) => row.oos_calmar)),
      oos_is_ratio: null,
      robust_score: null,
      accepted: false,
      acceptanceReasons: [],
    }))
  }, [rows, language, query.data?.combo_groups])
  const chartRows = useMemo(() => [...rows].sort((left, right) => Number(left.window_id) - Number(right.window_id)), [query.data?.rows])
  const parameterStability = useMemo(() => {
    const groups = new Map<string, { combo: Record<string, unknown>; windows: Set<number> }>()
    const byRow = new Map<WfaRow, string>()
    for (const row of chartRows) {
      const key = parameterSetKey(row.semantic_combo)
      if (!key || !row.semantic_combo) continue
      let group = groups.get(key)
      if (!group) {
        group = { combo: row.semantic_combo, windows: new Set() }
        groups.set(key, group)
      }
      group.windows.add(row.window_id)
      byRow.set(row, key)
    }
    const sorted = [...groups].sort(([a, left], [b, right]) => right.windows.size - left.windows.size || a.localeCompare(b))
    return {
      byRow,
      dominant: sorted[0],
      badges: new Map(sorted.map(([key, group], i) => [key, {
        label: comboLabel(group.combo, language), number: i + 1, tone: i === 0 ? 'main' : String((i - 1) % 3),
      }])),
      total: new Set(chartRows.map(row => row.window_id)).size,
    }
  }, [chartRows, language])
  const parameterBadge = (key?: string) => {
    const badge = key ? parameterStability.badges.get(key) : undefined
    if (!badge) return '—'
    const label = mosaic ? t('wfa.anonymousSet').replace('{n}', String(badge.number)) : badge.label
    return <span className="wfa-param" data-tone={badge.tone} title={label}>{label}</span>
  }
  const [dominantKey, dominantSet] = parameterStability.dominant ?? []
  const savedRetention = dominantKey
    ? groupedCombos.find(group => parameterSetKey(group.combo) === dominantKey)?.oos_is_ratio
    : null
  const windowLabel = (windowId: number | string) => wf(`視窗 ${windowId}`, `Window ${windowId}`)
  const windowLabels = chartRows.map((row) => windowLabel(row.window_id))
  const passedReviewCount = groupedCombos.filter((group) => group.accepted).length
  const mostSelectedCombo = groupedCombos.reduce<typeof groupedCombos[number] | undefined>((best, group) => {
    if (!best) return group
    const bestCount = best.selectedWindowCount ?? best.rows.length
    const groupCount = group.selectedWindowCount ?? group.rows.length
    return groupCount > bestCount ? group : best
  }, undefined)
  const isKey = selectedMetricFamily === 'sharpe' ? 'is_sharpe' : 'is_calmar'
  const oosKey = selectedMetricFamily === 'sharpe' ? 'oos_sharpe' : 'oos_calmar'
  const metricLabelEn = selectedMetricFamily === 'sharpe' ? 'Sharpe' : 'Calmar'
  const metricLabel = selectedMetricFamily === 'sharpe' ? wf('夏普率(Sharpe)', 'Sharpe') : wf('卡瑪比率(Calmar)', 'Calmar')
  const isLabel = wf('樣本內(IS)', 'IS')
  const oosLabel = wf('樣本外(OOS)', 'OOS')
  const isOosRatioLabel = wf('樣本外/樣本內(OOS / IS)', 'OOS / IS')
  const averageIsMetricLabel = wf(`平均樣本內(IS) ${metricLabel}`, `Average IS ${metricLabelEn}`)
  const averageOosMetricLabel = wf(`平均樣本外(OOS) ${metricLabel}`, `Average OOS ${metricLabelEn}`)
  const isMetricLabel = wf(`樣本內(IS) ${metricLabel}`, `IS ${metricLabelEn}`)
  const oosMetricLabel = wf(`樣本外(OOS) ${metricLabel}`, `OOS ${metricLabelEn}`)
  const metricHelpBody = selectedMetricFamily === 'sharpe'
    ? wf(
      '夏普率(Sharpe)是報酬相對波動的比率。前向分析(WFA)會分開顯示樣本內(IS，用來選參數)與樣本外(OOS，用來驗證)的夏普率；樣本外(OOS)才是防止過度配適時最需要看的部分。',
      'Sharpe is return relative to volatility. WFA separates IS, the in-sample period used to select parameters, from OOS, the out-of-sample period used to validate them; OOS is the more important anti-overfit check.',
    )
    : wf(
      '卡瑪比率(Calmar)是年化報酬除以最大回撤絕對值。前向分析(WFA)會分開顯示樣本內(IS，用來選參數)與樣本外(OOS，用來驗證)的卡瑪比率；樣本外(OOS)才是防止過度配適時最需要看的部分。',
      'Calmar is CAGR divided by absolute maximum drawdown. WFA separates IS, the in-sample period used to select parameters, from OOS, the out-of-sample period used to validate them; OOS is the more important anti-overfit check.',
    )
  const oosPositiveHelpBody = wf(
    '樣本外(OOS) > 0 是被選中視窗中，樣本外指標為正數的比例。它不是盈利保證，只是檢查表現是否集中在少數視窗。',
    'OOS > 0 is the share of selected windows with a positive out-of-sample metric. It is not a profit guarantee; it checks whether performance is concentrated in only a few windows.',
  )
  const metricLabelWithHelp = (label: string, body = metricHelpBody) => (
    <span className="metric-label-with-help">
      <span>{label}</span>
      <InfoHint label={label} body={body} />
    </span>
  )
  const wfaFieldHelp = (key: string) => {
    const copy: Record<string, string> = {
      median_oos: wf('被選中視窗樣本外(OOS)指標的中位數，比平均值較不容易被單一極端視窗扭曲。', 'Median OOS metric across selected windows; less sensitive to one extreme window than the average.'),
      worst_oos: wf('被選中視窗中最差的樣本外(OOS)指標，用來檢查弱視窗或市場狀態轉變(regime shift)。', 'Worst OOS metric among selected windows; use it to spot weak windows or regime shifts.'),
      average_oos_is: wf('平均樣本外(OOS)指標除以平均樣本內(IS)指標。過低可能代表過度擬合；過高也可能代表樣本或市場狀態(regime)不穩。', 'Average OOS divided by average IS. Low values may suggest overfit; very high values can also signal unstable samples or regimes.'),
      average_is: wf('樣本內(IS)是用來選參數的樣本內表現。它可以解釋選擇原因，但不能單獨證明策略有效。', 'IS is the in-sample performance used to select parameters. It explains selection, but does not prove the strategy by itself.'),
      average_oos: wf('樣本外(OOS)是參數選出後在樣本外視窗的表現，是閱讀前向分析(WFA)時最重要的驗證指標。', 'OOS is the out-of-sample performance after parameters are selected. It is the key validation metric in WFA.'),
      parameter_stability: wf('最常被選中的參數組佔所有視窗的比例。比例高代表參數選擇較集中，但仍要確認樣本外(OOS)表現。', 'Share of windows covered by the most selected parameter set. Higher concentration suggests stability, but still check OOS performance.'),
      selected_windows: wf('前向分析(WFA)中實際有「被選中最佳組合(selected optimum)」或固定策略驗證結果的視窗數。不是月份數，也不是交易次數。', 'Number of WFA windows with selected-optimum or fixed-policy validation rows. It is not months or trades.'),
      unique_sets: wf('不同的參數組或固定策略組數。數量太多可能代表參數不穩。', 'Number of distinct parameter or policy sets. Too many can indicate unstable selection.'),
      most_selected_set: wf('最多視窗選中的參數組。它代表穩定性線索，不代表一定是最佳或可實盤。', 'The set selected by the most windows. It is a stability clue, not proof that it is best or tradable.'),
      timeline: wf('逐視窗比較樣本內(IS)選參數表現與樣本外(OOS)驗證表現。重點是樣本外(OOS)是否穩定，而不是樣本內(IS)是否漂亮。', 'Compares IS selection performance and OOS validation performance window by window. The focus is OOS stability, not attractive IS numbers.'),
      parameter_drift: wf('顯示每個視窗選出的參數如何變動。大幅漂移可能代表策略對資料區間敏感。', 'Shows how selected parameters change across windows. Large drift can mean the strategy is sensitive to the sample period.'),
      oos_allocation: wf('每個樣本外(OOS)視窗內的平均資產權重。權重是持倉狀態，不等於該資產貢獻。', 'Average asset weights inside each OOS window. Weight is exposure state, not the asset contribution.'),
      asset_contribution: wf('資產對樣本外(OOS)結果的回報貢獻。正權重資產也可以有負貢獻。', 'Asset return contribution to OOS results. An asset with positive weight can still contribute negatively.'),
      asset: wf('資料供應商中的資產代號(symbol)。跨供應商比較前要確認代號定義一致。', 'Asset symbol from the data provider. Confirm symbol meaning before comparing across providers.'),
      avg_weight: wf('資產在視窗內的平均權重。高平均權重可能仍然伴隨負貢獻。', 'Average asset weight in the window. High average weight can still have negative contribution.'),
      active_windows: wf('該資產在多少個前向分析(WFA)視窗出現。這是穩定性線索，不是報酬證明。', 'Number of WFA windows where the asset appears. This is stability context, not return proof.'),
      contribution: wf('資產或視窗對總回報的貢獻。它可能受權重、時點和成本共同影響。', 'Contribution to total return by asset or window. It can be affected by weights, timing, and costs.'),
      top_allocation: wf('該視窗權重最大的幾個資產，用來快速看持倉集中度。', 'Largest weights in the window, useful for checking concentration quickly.'),
      top_contribution: wf('該視窗貢獻最大的幾個資產，用來分辨回報來源。', 'Largest contribution sources in the window, useful for separating return drivers.'),
      avg_exposure: wf('樣本外(OOS)視窗內平均曝險。可能包含多空或總曝險(gross exposure)效果。', 'Average exposure inside the OOS window. It may include long/short or gross-exposure effects.'),
      active_rebalances: wf('視窗內實際有持倉變化的再平衡次數。次數不代表換手率(turnover)大小。', 'Number of active rebalances in the window. Count does not show turnover size.'),
      risk_gates: wf('風控門檻觸發次數。觸發不一定自動淘汰，但需要看門檻(gate)設定和上下文。', 'Number of risk-gate events. Events do not automatically reject a run, but require reading the gate settings and context.'),
      family: wf('把相似參數組歸在一起的群組。群組只是閱讀輔助，不是獨立驗證。', 'Group of similar parameter sets. It is a reading aid, not independent validation.'),
      representative_set: wf('此族群的代表參數組。它未必是唯一最佳，只是用來代表該區域。', 'Representative set for the family. It may not be the single best row; it represents the region.'),
      avg_oos_sharpe: wf('族群或參數組在被選中視窗的平均樣本外(OOS)夏普率(Sharpe)。平均值會遮住弱視窗。', 'Average OOS Sharpe for a family or set across selected windows. Averages can hide weak windows.'),
      avg_oos_calmar: wf('族群或參數組在被選中視窗的平均樣本外(OOS)卡瑪比率(Calmar)，對最大回撤估算較敏感。', 'Average OOS Calmar for a family or set across selected windows. It is sensitive to drawdown estimation.'),
      semantic_set: wf('實際被選中的參數或策略語義組合。讀結論時應回到這個規則，而不是只看列 ID(row id)。', 'Actual selected parameter or strategy semantic combination. Interpret conclusions through this rule, not just row ids.'),
      selection_evidence: wf('此組合為何被選中或納入前向分析候選包(WFA pack)。它是來源說明，不等於通過。', 'Why this set was selected or included in the WFA pack. It explains provenance, not acceptance.'),
      robust_score: wf('穩健性綜合分數。公式受設定影響，應與樣本外(OOS)指標和原因一起看。', 'Composite robustness score. The formula depends on configuration, so read it with OOS metrics and reasons.'),
      windows_action: wf('展開後查看每個視窗的樣本內/樣本外(IS/OOS)日期、指標和連結回測。', 'Expand to inspect each window’s IS/OOS dates, metrics, and linked backtest.'),
      window: wf('前向分析(WFA)視窗編號。它是滾動切分序號，不是自然月。', 'WFA window number. It is a rolling split index, not a calendar month.'),
      train: wf('樣本內(IS)訓練/尋優期間，只應用來選參數，不應包含樣本外(OOS)證據。', 'IS training/search period. It selects parameters and should not include OOS evidence.'),
      test: wf('樣本外(OOS)驗證期間，是檢查參數是否泛化的主要證據。', 'OOS validation period. This is the main evidence for whether parameters generalize.'),
      full_backtest: wf('打開該視窗選中參數的完整回測詳情。連結是證據入口，不是額外驗證。', 'Open the full backtest for the selected window policy. The link is an evidence pointer, not extra validation.'),
    }
    return copy[key] || wf('這個欄位是前向分析(WFA)證據的一部分，請與視窗、參數、樣本外(OOS)和成本一起閱讀。', 'This field is part of WFA evidence; read it together with windows, parameters, OOS, and costs.')
  }
  const wfaLabelWithHelp = (label: string, key: string, side: 'left' | 'right' = 'right') => (
    <span className="metric-label-with-help">
      <span>{label}</span>
      <InfoHint side={side} label={label} body={wfaFieldHelp(key)} />
    </span>
  )
  const oosValues = chartRows.map((row) => row[oosKey])
  const isValues = chartRows.map((row) => row[isKey])
  const meanOos = mean(oosValues)
  const medianOos = median(oosValues)
  const worstOos = oosValues.filter((value): value is number => typeof value === 'number' && Number.isFinite(value)).reduce<number | null>((worst, value) => worst === null || value < worst ? value : worst, null)
  const positiveOosCount = oosValues.filter((value) => typeof value === 'number' && Number.isFinite(value) && value > 0).length
  const positiveOosRatio = chartRows.length ? positiveOosCount / chartRows.length : null
  const totalRiskGateEvents = chartRows.reduce((total, row) => total + (Number(row.oos_risk_gate_event_count || 0) || 0), 0)
  const hasLinkedBacktests = rows.some((row) => row.linked_backtest?.run_id && row.linked_backtest?.backtest_id)
  const meanIs = mean(isValues)
  const meanOosIsRatio = ratio(meanOos, meanIs)
  const mostSelectedShare = chartRows.length && mostSelectedCombo ? (mostSelectedCombo.selectedWindowCount ?? mostSelectedCombo.rows.length) / chartRows.length : null
  const selectionOutcomes: Array<{ window_id: number; objective: string; status: string; reason?: string | null; candidate_count?: number | null; rankable_count?: number | null; train_start?: string; train_end?: string; test_start?: string; test_end?: string }> = Array.isArray(batchMetadata.selection_outcomes) ? batchMetadata.selection_outcomes : []
  const searchCounts = new Set([...chartRows.map(row => row.candidate_count), ...selectionOutcomes.map(row => row.candidate_count)]
    .filter((count): count is number => typeof count === 'number' && Number.isInteger(count) && count >= 0))
  const counts = searchCounts.size ? [...searchCounts] : [batchMetadata.search_candidate_count].filter(count => Number.isInteger(count) && count >= 0)
  const notExecuted = selectionOutcomes.filter((item) => item.status === 'not_selected')
  const windowStatuses = new Map<number, 'pass' | 'review' | 'unknown'>()
  rows.forEach((row) => {
    const status = row.accepted === false || row.review_status === 'Review' ? 'review'
      : row.accepted === true || row.review_status === 'Pass' ? 'pass' : 'unknown'
    const prior = windowStatuses.get(row.window_id)
    windowStatuses.set(row.window_id, prior === 'review' || status === 'review' ? 'review' : prior === 'unknown' || status === 'unknown' ? 'unknown' : 'pass')
  })
  notExecuted.forEach((item) => { if (windowStatuses.get(item.window_id) !== 'review') windowStatuses.set(item.window_id, 'unknown') })
  const passCount = [...windowStatuses.values()].filter((status) => status === 'pass').length
  const reviewCount = [...windowStatuses.values()].filter((status) => status === 'review').length
  const unknownCount = [...windowStatuses.values()].filter((status) => status === 'unknown').length
  const skippedWindowCount = new Set(notExecuted.map((item) => item.window_id)).size
  const noEligibleCount = notExecuted.filter((item) => item.reason === 'no_eligible_candidates').length
  const warmupProjection: Array<{ window_id: number; scope: string; complete?: boolean | null }> = Array.isArray(batchMetadata.warmup_projection) ? batchMetadata.warmup_projection : []
  const warmupWindowIds = Array.from(new Set([...rows.map((row) => row.window_id), ...selectionOutcomes.map((item) => item.window_id), ...warmupProjection.map((item) => item.window_id)])).filter((id) => id != null).sort((a, b) => a - b)
  const warmupComplete = (windowId: number, scope: string): boolean | null => {
    const matches = warmupProjection.filter((item) => item.window_id === windowId && item.scope === scope)
    const complete = matches.length === 1 ? matches[0].complete : null
    return complete === true ? true : complete === false ? false : null
  }
  const warmupStatus = (windowId: number, scope: string) => {
    const complete = warmupComplete(windowId, scope)
    return complete === true ? wf('完整', 'Complete') : complete === false ? wf('不足', 'Incomplete') : wf('未記錄', 'Not recorded')
  }
  const warmupSummary = (scope: string) => {
    const incomplete = warmupWindowIds.filter((id) => warmupComplete(id, scope) === false).length
    const unknown = warmupWindowIds.filter((id) => warmupComplete(id, scope) === null).length
    return `${wf('不足', 'Incomplete')} ${incomplete}/${warmupWindowIds.length}${unknown ? ` · ${wf('未記錄', 'Not recorded')} ${unknown}` : ''}`
  }
  const intervalRows = chartRows.map((row) => {
    const dates = [row.train_start_date, row.train_end_date, row.test_start_date, row.test_end_date]
    const times = dates.map((date) => date && /^\d{4}-\d{2}-\d{2}/.test(date) ? Date.parse(date.slice(0, 10)) : NaN)
    return { row, dates, times }
  }).filter(({ times }) => times.every(Number.isFinite) && times[0] <= times[1] && times[1] < times[2] && times[2] <= times[3])
  const intervalMin = Math.min(...intervalRows.map(({ times }) => times[0]))
  const intervalMax = Math.max(...intervalRows.map(({ times }) => times[3]))
  const intervalSpan = intervalMax - intervalMin || 1
  const actualWindowCount = Number(batchMetadata.actual_window_count ?? new Set(rows.map((row) => row.window_id)).size)
  const researchMode = String(batchMetadata.research_mode || 'unknown')
  const modeLabel = researchMode === 'is_optimization' ? wf('IS 參數搜尋', 'IS parameter search')
    : researchMode === 'fixed_parameter_validation' ? wf('固定參數驗證', 'Fixed parameter validation')
    : researchMode === 'fixed_policy_validation' ? wf('固定策略驗證', 'Fixed policy validation') : wf('未記錄', 'Not recorded')
  const rankingObjective = rows[0]?.selection_metric || rows[0]?.objective || null
  const verdictStatus = isReadmeDemoPayload ? wf('示範：未驗證', 'Demo: not validated')
    : !rows.length && notExecuted.length ? wf('沒有選取參數', 'No parameters selected')
    : notExecuted.length ? wf('部分視窗未執行', 'Some windows not executed')
    : reviewCount ? wf('需檢視', 'Needs Review')
    : unknownCount || !rows.length ? wf('未知', 'Unknown')
    : wf('通過', 'Pass')
  const verdictReasonSummary = wf(
    `依已保存視窗結果：通過 ${passCount}、需檢視 ${reviewCount}、未知 ${unknownCount}；其中 ${skippedWindowCount} 個視窗有未執行目標。`,
    `Saved window results: Pass ${passCount}, Review ${reviewCount}, unknown ${unknownCount}; ${skippedWindowCount} windows have an objective not executed.`,
  )
  const searchSpace = researchMode === 'fixed_policy_validation' || researchMode === 'fixed_parameter_validation'
    ? modeLabel
    : !counts.length ? '—'
    : counts.length > 1 ? t('wfa.candidateRange').replace('{range}', Math.min(...counts) + '–' + Math.max(...counts))
    : counts[0] === 0 ? t('wfa.candidateRange').replace('{range}', '0')
    : t('wfa.searchPerWindow').replace('{n}', String(counts[0]))
  const driftParamKeys = Array.from(
    new Set(
      chartRows.flatMap((row) =>
        Object.entries(row.semantic_combo || {})
          .filter(([, value]) => typeof value === 'number' && Number.isFinite(value))
          .map(([key]) => key),
      ),
    ),
  ).sort()

  useEffect(() => {
    if (runId && runId !== selectedWfaRunId) {
      setSelectedWfaRunId(runId)
    }
  }, [runId, selectedWfaRunId, setSelectedWfaRunId])

  const mosaicControl = <button type="button" className="inline-action-button inline-action-button-compact" aria-pressed={mosaic} onClick={() => setMosaic(!mosaic)}>{mosaic ? wf('Mosaic 已開','Mosaic on') : wf('Mosaic 關閉','Mosaic off')}</button>
  const runSelector = <CustomSelect
    className="wfa-run-select"
    value={runId}
    placeholder={t('common.select')}
    loading={runsQuery.isFetching}
    loadingLabel={t('common.loading.wfa')}
    redactValues mosaic={mosaic}
    options={(runsQuery.data || []).map((run: any) => ({
      value: run.run_id,
      label: displayWfaRunLabel(run, language),
    }))}
    onChange={(nextRunId) => navigate({ to: '/wfa', search: { runId: nextRunId } })}
  />

  if (!runId) {
    return <div className={`page-stack metrics-cosmos wfa-results-page${mosaic ? ' share-mosaic-mode' : ''}`}>
      <SectionCard title={t('wfa.title')}>
        <div className="selector-shell wfa-selector-controls">{runSelector}{mosaicControl}</div>
        {runsQuery.isLoading && <div className="inline-loading muted">{t('common.loading.wfa')}</div>}
        {runsQuery.error && <div className="page-error">{wf('無法載入前向分析 (WFA) 資料。', 'Unable to load WFA data.')}</div>}
        {runsQuery.data && runsQuery.data.length === 0 && <MissingState message={t('wfa.noOutputs')} />}
        <div className="wfa-start-guide">
          <p>{t('wfa.startGuide')}</p>
          <Link to="/run-center" className="inline-action-button">{t('commandCenter.openRunCenter')}</Link>
        </div>
      </SectionCard>
    </div>
  }
  if (runsQuery.isLoading || query.isLoading) {
    return <div className="page-loading" role="status">{t('common.loading.wfa')}</div>
  }
  if (runsQuery.data && runsQuery.data.length === 0) {
    return <MissingState message={t('wfa.noOutputs')} />
  }
  if (runsQuery.data?.length && !hasResolvedRun) {
    return <MissingState message={t('wfa.missingRun')} />
  }
  if (query.error || !query.data) {
    return <div className="page-error">{wf('無法載入前向分析 (WFA) 資料。', 'Unable to load WFA data.')}</div>
  }

  const toggleExpanded = (comboKey: string) => {
    setExpandedComboKeys((current) =>
      current.includes(comboKey)
        ? current.filter((item) => item !== comboKey)
        : [...current, comboKey],
    )
  }

  return (
    <div className={`page-stack metrics-cosmos wfa-results-page${mosaic ? ' share-mosaic-mode' : ''}`}>
      <SectionCard
        title={isRollingValidation ? t('wfa.rollingValidationTitle') : t('wfa.title')}
        subtitle={
          researchMode === 'fixed_policy_validation'
            ? wf('每個視窗以固定策略在測試期驗證，不重新選擇參數。', 'Each window validates the fixed strategy in its test period without reselecting parameters.')
            : researchMode === 'fixed_parameter_validation'
              ? wf('每個視窗驗證同一組已設定參數。', 'Each window validates the single configured parameter set.')
              : researchMode === 'is_optimization'
                ? wf('每個視窗在訓練期選擇參數，再於測試期驗證。', 'Each window selects parameters in its training period, then validates them in its test period.')
                : wf('此結果未記錄研究模式。', 'The research mode was not recorded for this result.')
        }
      >
        <div className="selector-shell">
          <div className="wfa-selector-controls">
              {runSelector}
                <select
                  className="text-input text-input-compact"
                  aria-label={wf('排名指標', 'Ranking metric')}
                  value={selectedMetricFamily}
                  onChange={(event) => setSelectedMetricFamily(event.target.value as 'sharpe' | 'calmar')}
                >
                  <option value="sharpe">{wf('夏普率(Sharpe)', 'Sharpe')}</option>
                  <option value="calmar">{wf('卡瑪比率(Calmar)', 'Calmar')}</option>
                </select>
              {mosaicControl}
          </div>
          {mosaic ? <p className="muted">{wf('策略設定已遮罩','Strategy settings hidden')}</p> : <StrategyRulesPanel summary={strategySummary} loading={query.isLoading} className="wfa-strategy-summary" collapsible includeTime />}
        </div>
        <div className="wfa-secondary-line">
          <span>{wf('研究模式', 'Research mode')}: {modeLabel}</span>
          <span>{wf('實際視窗', 'Windows')}: {actualWindowCount}</span>
          <span>{wf('排名依據', 'Ranking objective')}: {isRollingValidation ? wf('固定策略', 'Fixed policy') : rankingObjective || wf('未記錄', 'Not recorded')}</span>
        </div>
        <div className="wfa-consistency">
          <span>{t('wfa.dominantSet')} {parameterBadge(dominantKey)}</span>
          {dominantSet && <strong>{t('wfa.stabilityCounts').replace('{same}', String(dominantSet.windows.size))
            .replace('{total}', String(Math.max(parameterStability.total, Number.isFinite(actualWindowCount) ? actualWindowCount : 0, windowStatuses.size))).replace('{sets}', String(parameterStability.badges.size))}</strong>}
          <span>{searchSpace}</span>
          <span>{t('wfa.savedRetention')} <strong title={savedRetention == null ? undefined : String(savedRetention)}>{savedRetention == null ? '—' : formatMetric(savedRetention)}</strong></span>
        </div>
        {intervalRows.length > 0 && <div className="wfa-window-flow" aria-label={wf('各視窗訓練及測試日期', 'Train and test dates by window')}>
          <strong>{wf('訓練 / 測試期間', 'Train / test periods')} · {new Date(intervalMin).toISOString().slice(0, 10)} → {new Date(intervalMax).toISOString().slice(0, 10)}</strong>
          <div><span className="wfa-interval-train">　</span> {wf('訓練', 'Train')}　<span className="wfa-interval-test">　</span> {wf('測試', 'Test')}</div>
          <table className="data-table"><tbody>{intervalRows.map(({ row, dates, times }) => <tr key={`${row.window_id}-${row.objective || ''}`}>
            <td style={{ width: 80, whiteSpace: 'nowrap' }}>{wf('視窗', 'Window')} {row.window_id}</td>
            <td><div className="wfa-interval-track">
              <span tabIndex={0} role="img" aria-label={`${wf('訓練', 'Train')}: ${dates[0]} → ${dates[1]}`} className="wfa-interval-train" title={`${wf('訓練', 'Train')}: ${dates[0]} → ${dates[1]}`} style={{ left: `${(times[0] - intervalMin) / intervalSpan * 100}%`, width: `${Math.max((times[1] - times[0]) / intervalSpan * 100, 0.4)}%` }} />
              <span tabIndex={0} role="img" aria-label={`${wf('測試', 'Test')}: ${dates[2]} → ${dates[3]}`} className="wfa-interval-test" title={`${wf('測試', 'Test')}: ${dates[2]} → ${dates[3]}`} style={{ left: `${(times[2] - intervalMin) / intervalSpan * 100}%`, width: `${Math.max((times[3] - times[2]) / intervalSpan * 100, 0.4)}%` }} />
            </div></td>
            <td className="wfa-gantt-parameter">{parameterBadge(parameterStability.byRow.get(row))}</td>
          </tr>)}</tbody></table>
          {intervalRows.length < chartRows.length && <small>{wf('部分視窗缺少有效日期，未顯示。', 'Some windows lack valid dates and are omitted.')}</small>}
        </div>}
        {(chartRows.length > 0 || notExecuted.length > 0) && <div className="wfa-window-flow">
          <strong>{wf('逐窗結果', 'Window results')}</strong>
          <table className="data-table wfa-window-results"><thead><tr>
            <th>{wf('視窗', 'Window')}</th><th>{wf('訓練 → 測試', 'Train → test')}</th><th>{wf('已選參數', 'Selected parameters')}</th>
            <th className="wfa-number">IS / OOS {metricLabelEn}</th><th className="wfa-number">{wf('候選 / 可排名', 'Candidates / rankable')}<InfoHint label={wf('候選 / 可排名', 'Candidates / rankable')} body={wf('候選是本窗運算的組數；可排名是符合條件且排名指標有效的組數。固定策略沒有排名。', 'Candidates are the sets evaluated in this window; rankable sets meet the conditions and have a valid ranking metric. Fixed policies are not ranked.')} /></th><th>{wf('狀態', 'Status')}</th>
          </tr></thead><tbody>
            {chartRows.map((row) => <tr key={`selected-${row.window_id}-${row.objective || ''}`}>
              <td>{row.window_id}</td><td>{row.train_start_date?.slice(0, 10) || '—'} → {row.train_end_date?.slice(0, 10) || '—'}<br />{row.test_start_date?.slice(0, 10) || '—'} → {row.test_end_date?.slice(0, 10) || '—'}</td>
              <td>{parameterBadge(parameterStability.byRow.get(row))}</td>
              <td className="wfa-number"><span className="wfa-is" title={row[isKey] == null ? undefined : String(row[isKey])}>{row[isKey] == null ? '—' : formatMetric(row[isKey])}</span> / <strong title={row[oosKey] == null ? undefined : String(row[oosKey])}>{row[oosKey] == null ? '—' : formatMetric(row[oosKey])}</strong></td>
              <td className="wfa-number">{row.candidate_count ?? '—'} / {row.rankable_count ?? '—'}</td>
              <td><span className="wfa-status" data-review={row.review_status === 'Review' && row.oos_closed_trade_count !== 0 && row[oosKey] != null || undefined}>{row.oos_closed_trade_count === 0 ? wf('無平倉交易', 'No closed trades') : row[oosKey] == null ? wf('指標未定義', 'Metric unavailable') : row.review_status === 'Pass' ? t('wfa.pass') : row.review_status === 'Review' ? t('wfa.needsReview') : wf('未記錄', 'Not recorded')}</span></td>
            </tr>)}
            {notExecuted.map((item) => <tr key={`not-selected-${item.window_id}-${item.objective}`}>
              <td>{item.window_id}</td><td>{item.train_start?.slice(0, 10) || '—'} → {item.train_end?.slice(0, 10) || '—'}<br />{item.test_start?.slice(0, 10) || '—'} → {item.test_end?.slice(0, 10) || '—'}</td>
              <td>—</td><td className="wfa-number">—</td><td className="wfa-number">{item.candidate_count ?? '—'} / {item.rankable_count ?? '—'}</td>
              <td><span className="wfa-status">{item.reason === 'no_eligible_candidates' ? wf('沒有合格候選', 'No eligible candidate') : wf('指標不可排名', 'No rankable metric')} ({item.objective})</span></td>
            </tr>)}
          </tbody></table>
        </div>}
        {legacyGridDetected ? (
          <div className="research-feedback-banner" style={{ marginBottom: '0.75rem' }}>
            {wf('此檔案包含網格診斷列，並不是嚴格的一視窗一組最佳參數的前向分析 (WFA) 輸出。可查看候選診斷，但不應作為正式通過 / 不通過依據。', 'This file includes grid diagnostic rows rather than strict one-best-parameter-set-per-window WFA output. You can inspect candidate diagnostics, but should not use them as the formal pass/fail basis.')}
          </div>
        ) : null}
        <div className="wfa-check-line">
          <strong>{wf('摘要檢查', 'Summary check')}: {verdictStatus}</strong>
          <InfoHint label={wf('摘要檢查', 'Summary check')} body={verdictReasonSummary} />
          {actualWindowCount === 1 && <span>{wf('單一視窗不足以判斷跨時期可靠性。', 'One window cannot establish reliability across periods.')}</span>}
        </div>
        <details className="research-feedback-banner"><summary>{wf('區間前暖機歷史', 'Pre-window warmup history')} · IS: {warmupWindowIds.length ? warmupSummary('train') : wf('未記錄', 'Not recorded')} · OOS: {warmupWindowIds.length ? warmupSummary('test') : wf('未記錄', 'Not recorded')}</summary>
          <p>{wf('分別顯示樣本內（IS）與樣本外（OOS）開始前的歷史是否足夠；不足不代表整段沒有交易。', 'Shows whether there is enough history before each in-sample (IS) and out-of-sample (OOS) interval; insufficient history does not mean there were no trades throughout the interval.')}</p>
          {warmupWindowIds.length ? warmupWindowIds.map((id) => <div key={`warmup-${id}`}>{wf('視窗', 'Window')} {id} · IS: {warmupStatus(id, 'train')} · OOS: {warmupStatus(id, 'test')}</div>) : <div>{wf('未記錄', 'Not recorded')}</div>}
        </details>
        {notExecuted.length > 0 && <details className="research-feedback-banner"><summary>{wf(`${skippedWindowCount} 個視窗有 ${notExecuted.length} 項排名目標未選取`, `${notExecuted.length} objectives not selected across ${skippedWindowCount} windows`)} · {wf('沒有合格候選', 'No eligible candidate')} {noEligibleCount} · {wf('其他原因', 'Other reasons')} {notExecuted.length - noEligibleCount}</summary>{notExecuted.map((item) => `${item.window_id} / ${item.objective}: ${item.reason === 'no_eligible_candidates' ? wf('沒有符合條件的參數', 'no eligible candidate') : wf('目標指標不可排名', 'objective unavailable')}`).join('； ')}</details>}
        {rows.length > 0 && <><div className="shortlist-summary-strip wfa-primary-strip">
          <div className="shortlist-summary-card"><div className="summary-chip-label">{wfaLabelWithHelp(wf('視窗數', 'Windows'), 'selected_windows')}</div><div className="summary-chip-value">{actualWindowCount}</div></div>
          <div className="shortlist-summary-card"><div className="summary-chip-label">{wfaLabelWithHelp(wf(`平均樣本外 ${metricLabel}`, `Mean OOS ${metricLabelEn}`), 'average_oos')}</div><div className="summary-chip-value">{formatMetric(meanOos, 2)}</div><div className="muted">{wfaLabelWithHelp(wf('平均 IS', 'Mean IS'), 'average_is')} {formatMetric(meanIs, 2)}</div></div>
          <div className="shortlist-summary-card"><div className="summary-chip-label">{wf('指標為正的視窗', 'Windows with positive metric')}<InfoHint label={wf('指標為正的視窗', 'Windows with positive metric')} body={wf('所選樣本外指標大於零的視窗比例，不代表獲利視窗比例。', 'Share of windows where the selected OOS metric is positive; this is not the share of profitable windows.')} /></div><div className="summary-chip-value">{formatPercent(positiveOosRatio)}</div><div className="muted">{wfaLabelWithHelp(wf('中位數', 'Median'), 'median_oos')} {formatMetric(medianOos, 2)} · {wfaLabelWithHelp(wf('最差', 'Worst'), 'worst_oos')} {formatMetric(worstOos, 2)}</div></div>
          <div className="shortlist-summary-card"><div className="summary-chip-label">{wfaLabelWithHelp(wf('平均 OOS / IS', 'Mean OOS / IS'), 'average_oos_is')}</div><div className="summary-chip-value">{formatMetric(meanOosIsRatio, 2)}</div></div>
        </div>
        <div className="wfa-secondary-line">
          <span>{wfaLabelWithHelp(isRollingValidation ? wf('已驗證策略', 'Validated strategies') : wf('獨立參數組', 'Unique sets'), 'unique_sets')}: {groupedCombos.length}</span>
          <span>{isRollingValidation ? wf('通過策略', 'Passing policies') : wf('通過參數組', 'Passing sets')}: {passedReviewCount}<InfoHint label={wf('通過參數組', 'Passing sets')} body={wf('逐組依既有門檻檢查，不代表整份 WFA 已通過。', 'Each set is checked against existing gates; this is not an overall WFA pass.')} /></span>
          {!isRollingValidation && <span>{wfaLabelWithHelp(wf('最多次選中', 'Most selected'), 'most_selected_set')}: <span className="mosaic-private-text" data-private-strategy>{mosaic ? wf('已遮罩', 'Hidden') : mostSelectedCombo?.comboLabel || '—'}</span> ({mostSelectedCombo ? mostSelectedCombo.selectedWindowCount ?? mostSelectedCombo.rows.length : '—'})</span>}
          {!isRollingValidation && <span>{wfaLabelWithHelp(wf('參數穩定度', 'Parameter stability'), 'parameter_stability')}: {formatPercent(mostSelectedShare)}</span>}
          <span>{wf('視窗切分', 'Window sizing')}: {windowSizingLabel}<InfoHint label={windowSizingLabel} body={`${windowSizingBody} ${effectiveWindowText}`} /></span>
          {!isRollingValidation && <span>{wf('候選篩選', 'Candidate filter')}: {selectionConstraintText}<InfoHint label={selectionConstraintText} body={selectionConstraintBody} /></span>}
        </div>
        </>}
        {chartRows.length > 0 && <>
        <div className="section-subheading">
          {wf('各視窗 IS／OOS 績效', 'IS / OOS performance by window')}
          <InfoHint label={wf('樣本內/樣本外(IS/OOS)指標', 'IS / OOS Metrics')} body={`${wfaFieldHelp('timeline')}\n\n${metricHelpBody}`} />
        </div>
        <Plot
          data={[
            {
              type: 'bar',
              name: `${isLabel} ${metricLabel}`,
              x: windowLabels,
              y: chartRows.map((row) => row[isKey] ?? null),
              customdata: chartRows.map((row) => [
                row.window_id,
                row.train_start_date || '-',
                row.train_end_date || '-',
                row.test_start_date || '-',
                row.test_end_date || '-',
                mosaic ? wf('已遮罩','Hidden') : comboLabel(row.semantic_combo || {}, language),
                row[isKey],
                row[oosKey],
                ratio(row[oosKey], row[isKey]),
                row.oos_total_return,
                row.oos_calmar,
                row.candidate_count,
                isRollingValidation ? wf('固定策略，沒有排名', 'Fixed policy; no ranking') : selectionEvidenceLabel(row.selection_evidence, language),
              ]),
              hovertemplate:
                `<b>${wf('視窗', 'Window')} %{customdata[0]}</b><br>${isRollingValidation ? wf('固定策略', 'Fixed Policy') : wf('選中組合', 'Selected Set')}: %{customdata[5]}<br>${wf('訓練區間', 'Train')}: %{customdata[1]} -> %{customdata[2]}<br>${wf('測試區間', 'Test')}: %{customdata[3]} -> %{customdata[4]}<br>${wf('依據', 'Basis')}: %{customdata[12]}<br>${wf('候選數', 'Candidates')}: %{customdata[11]}<br><br>${isLabel} ` +
                metricLabel +
                `: %{customdata[6]:.3f}<br>${oosLabel} ` +
                metricLabel +
                `: %{customdata[7]:.3f}<br>${isOosRatioLabel}: %{customdata[8]:.3f}<br>${wf('樣本外(OOS)報酬', 'OOS Return')}: %{customdata[9]:.1%}<br>${wf('樣本外(OOS)卡瑪比率(Calmar)', 'OOS Calmar')}: %{customdata[10]:.3f}<extra></extra>`,
              marker: { color: '#7e9bcc' },
            },
            {
              type: 'bar',
              name: `${oosLabel} ${metricLabel}`,
              x: windowLabels,
              y: chartRows.map((row) => row[oosKey] ?? null),
              customdata: chartRows.map((row) => [
                row.window_id,
                row.train_start_date || '-',
                row.train_end_date || '-',
                row.test_start_date || '-',
                row.test_end_date || '-',
                mosaic ? wf('已遮罩','Hidden') : comboLabel(row.semantic_combo || {}, language),
                row[isKey],
                row[oosKey],
                ratio(row[oosKey], row[isKey]),
                row.oos_total_return,
                row.oos_calmar,
                row.candidate_count,
                isRollingValidation ? wf('固定策略，沒有排名', 'Fixed policy; no ranking') : selectionEvidenceLabel(row.selection_evidence, language),
              ]),
              hovertemplate:
                `<b>${wf('視窗', 'Window')} %{customdata[0]}</b><br>${isRollingValidation ? wf('固定策略', 'Fixed Policy') : wf('選中組合', 'Selected Set')}: %{customdata[5]}<br>${wf('訓練區間', 'Train')}: %{customdata[1]} -> %{customdata[2]}<br>${wf('測試區間', 'Test')}: %{customdata[3]} -> %{customdata[4]}<br>${wf('依據', 'Basis')}: %{customdata[12]}<br>${wf('候選數', 'Candidates')}: %{customdata[11]}<br><br>${isLabel} ` +
                metricLabel +
                `: %{customdata[6]:.3f}<br>${oosLabel} ` +
                metricLabel +
                `: %{customdata[7]:.3f}<br>${isOosRatioLabel}: %{customdata[8]:.3f}<br>${wf('樣本外(OOS)報酬', 'OOS Return')}: %{customdata[9]:.1%}<br>${wf('樣本外(OOS)卡瑪比率(Calmar)', 'OOS Calmar')}: %{customdata[10]:.3f}<extra></extra>`,
              marker: { color: '#dbac30' },
            },
          ]}
          layout={makeChartLayout({
            xTitle: wf('前向分析 (WFA) 視窗', 'WFA Window'),
            yTitle: metricLabel,
            barmode: 'group',
            xaxis: { type: 'category', categoryorder: 'array', categoryarray: windowLabels },
          })}
          config={plotConfig}
          className="plot-card"
          useResizeHandler
          style={{ width: '100%', height: '360px' }}
        />
        </>}
        {driftParamKeys.length ? (
          <>
            <div className="section-subheading" style={{ marginTop: '1rem' }}>{wfaLabelWithHelp(wf('參數漂移', 'Parameter Drift'), 'parameter_drift')}</div>
            <Plot
              data={driftParamKeys.map((key, index) => ({
                type: 'scatter',
                mode: 'lines+markers',
                name: mosaic ? `${wf('參數','Parameter')} ${index + 1}` : key,
                x: windowLabels,
                y: chartRows.map((row) => {
                  const value = row.semantic_combo?.[key]
                  return typeof value === 'number' && Number.isFinite(value) ? value : null
                }),
                customdata: chartRows.map((row) => [
                  row.window_id,
                  mosaic ? wf('已遮罩','Hidden') : escapePlotlyText(comboLabel(row.semantic_combo || {}, language)),
                  row.train_start_date || '-',
                  row.train_end_date || '-',
                  row.test_start_date || '-',
                  row.test_end_date || '-',
                  row[isKey],
                  row[oosKey],
                ]),
                hovertemplate:
                  `<b>${wf('視窗', 'Window')} %{customdata[0]}</b><br>${isRollingValidation ? wf('固定策略', 'Fixed Policy') : wf('選中組合', 'Selected Set')}: %{customdata[1]}<br>${wf('訓練區間', 'Train')}: %{customdata[2]} -> %{customdata[3]}<br>${wf('測試區間', 'Test')}: %{customdata[4]} -> %{customdata[5]}<br><br>` +
                  (mosaic ? '' : `${escapePlotlyText(key)}: %{y}<br>`) +
                  `${isLabel} ` +
                  metricLabel +
                  `: %{customdata[6]:.3f}<br>${oosLabel} ` +
                  metricLabel +
                  ': %{customdata[7]:.3f}<extra></extra>',
                marker: { color: ['#7e9bcc', '#dbac30', '#79b77a', '#d17878', '#a98bd8'][index % 5] },
              }))}
              layout={makeChartLayout({
                xTitle: wf('前向分析 (WFA) 視窗', 'WFA Window'),
                yTitle: wf('參數值', 'Parameter Value'),
                xaxis: { type: 'category', categoryorder: 'array', categoryarray: windowLabels },
                yaxis: { showticklabels: !mosaic },
                legend: { orientation: 'h' },
              })}
              config={plotConfig}
              className="plot-card"
              useResizeHandler
              style={{ width: '100%', height: '300px' }}
            />
          </>
        ) : null}
        {diagnosticRowCount > 0 ? (
          <details className="diagnostic-details" open={rows.length === 0 ? true : undefined} style={{ marginTop: '1rem' }}>
            <summary>{wf(`候選診斷（${diagnosticRowCount} 列）`, `Candidate Diagnostics (${diagnosticRowCount} rows)`)}</summary>
            <p className="muted">{wf('列出訓練期的篩選結果；不代表測試期績效。', 'Training-period screening does not represent test-period performance.')}</p>
            <div className="data-table-wrap"><table className="data-table" style={{ minWidth: 800 }}><thead><tr>
              <th>{wf('視窗', 'Window')}</th><th>{wf('候選參數', 'Parameters')}</th><th>{wf('篩選結果及原因', 'Gate and reasons')}</th>
              <th>{wf('調整次數／門檻', 'Adjustments / minimum')}</th><th>{wf('曝險／門檻', 'Exposure / minimum')}</th><th>{wf('非零回報日／門檻', 'Nonzero days / minimum')}</th><th>{wf('明細', 'Detail')}</th>
            </tr></thead><tbody>{trainingDiagnostics.map((row, index) => <tr key={`${row.window_id}-${index}`}>
              <td>{row.window_id}</td><td><span className="mosaic-private-text" data-private-strategy>{mosaic ? wf('已遮罩', 'Hidden') : typeof row.semantic_combo === 'string' ? row.semantic_combo : comboLabel(row.semantic_combo || row.combo || {}, language)}</span></td>
              <td>{row.candidate_viability_pass === true ? wf('符合', 'Eligible') : row.candidate_viability_pass === false ? wf('未符合', 'Not eligible') : '—'} {String(row.candidate_viability_reasons || '').split(';').map((reason) => reason.trim()).filter(Boolean).map((reason) => reviewReasonLabel(reason, language)).join('； ')}</td>
              <td>{row.is_active_rebalance_count ?? '—'} / {selectionConstraintsMetadata.min_is_active_rebalances ?? '—'}</td>
              <td>{formatPercentPrecise(row.is_exposure_ratio)} / {formatPercentPrecise(selectionConstraintsMetadata.min_is_exposure_ratio)}</td>
              <td>{row.is_nonzero_return_days ?? '—'} / {selectionConstraintsMetadata.min_is_nonzero_return_days ?? '—'}</td>
              <td>{row.linked_backtest_run_id && row.linked_backtest_id ? <Link className="inline-action-button inline-action-button-compact" to="/metrics/backtests" search={{runId: row.linked_backtest_run_id, backtestId: row.linked_backtest_id}}>{wf('查看／重播', 'View / replay')}</Link> : '—'}</td>
            </tr>)}</tbody></table></div>
          </details>
        ) : null}
      </SectionCard>

      {showPortfolioPanels ? (
        <SectionCard
          title={isRollingValidation ? t('wfa.windowPortfolioValidation') : t('wfa.windowPortfolioEvidence')}
          subtitle={t('wfa.windowPortfolioSubtitle')}
        >
          <div className="section-subheading">{wfaLabelWithHelp(wf('樣本外(OOS)視窗配置', 'OOS Window Allocation'), 'oos_allocation')}</div>
          <Plot
            data={portfolioAssets.map((asset, index) => ({
              type: 'bar',
              name: assetLabel(asset),
              x: portfolioAllocationWindows.map((window) => windowLabel(window.window_id)),
              y: portfolioAllocationWindows.map((window) => {
                const weight = window.weights.find((item) => item.asset === asset)
                return typeof weight?.avg_weight === 'number' ? weight.avg_weight : 0
              }),
              customdata: portfolioAllocationWindows.map((window) => {
                const weight = window.weights.find((item) => item.asset === asset)
                return [
                  window.window_id,
                  mosaic ? wf('已遮罩','Hidden') : comboLabel(window.semantic_combo || {}, language),
                  window.test_start_date || '-',
                  window.test_end_date || '-',
                  weight?.avg_weight ?? null,
                  weight?.last_weight ?? null,
                  window.avg_exposure ?? null,
                  window.active_rebalance_count ?? null,
                ]
              }),
              hovertemplate:
                `<b>%{fullData.name}</b><br>${wf('視窗', 'Window')} %{customdata[0]}<br>${wf('策略', 'Strategy')}: %{customdata[1]}<br>${wf('測試區間', 'Test')}: %{customdata[2]} -> %{customdata[3]}<br>${wf('平均權重', 'Average Weight')}: %{customdata[4]:.1%}<br>${wf('最後權重', 'Last Weight')}: %{customdata[5]:.1%}<br>${wf('平均曝險', 'Average Exposure')}: %{customdata[6]:.1%}<br>${wf('有效再平衡', 'Active Rebalances')}: %{customdata[7]}<extra></extra>`,
              marker: { color: ['#7e9bcc', '#dbac30', '#79b77a', '#d17878', '#a98bd8', '#63b3b8'][index % 6] },
            }))}
            layout={makeChartLayout({
              xTitle: wf('前向分析 (WFA) 視窗', 'WFA Window'),
              yTitle: wf('平均樣本外(OOS)權重', 'Average OOS Weight'),
              barmode: 'stack',
              xaxis: { type: 'category' },
              yaxis: { tickformat: '.0%' },
              legend: { orientation: 'h' },
            })}
            config={plotConfig}
            className="plot-card"
            useResizeHandler
            style={{ width: '100%', height: '340px' }}
          />
          <div className="section-subheading" style={{ marginTop: '1rem' }}>{wfaLabelWithHelp(wf('樣本外(OOS)資產貢獻', 'OOS Asset Contribution'), 'asset_contribution')}</div>
          <div className="grid-two">
            <Plot
              data={[
                {
                  type: 'bar',
                  name: wf('報酬貢獻', 'Return Contribution'),
                  x: portfolioAssetSummary.map((item) => assetLabel(item.asset)),
                  y: portfolioAssetSummary.map((item) => item.return_contribution),
                  customdata: portfolioAssetSummary.map((item) => [
                    assetLabel(item.asset),
                    item.mean_avg_weight ?? null,
                    item.active_windows ?? null,
                    item.return_contribution ?? null,
                  ]),
                  hovertemplate:
                    `<b>%{customdata[0]}</b><br>${wf('報酬貢獻', 'Return Contribution')}: %{customdata[3]:.2%}<br>${wf('平均權重', 'Average Weight')}: %{customdata[1]:.1%}<br>${wf('有效視窗', 'Active Windows')}: %{customdata[2]}<extra></extra>`,
                  marker: { color: '#dbac30' },
                },
              ]}
              layout={makeChartLayout({
                xTitle: wf('資產', 'Asset'),
                yTitle: wf('報酬貢獻', 'Return Contribution'),
                yaxis: { tickformat: '.0%' },
              })}
              config={plotConfig}
              className="plot-card"
              useResizeHandler
              style={{ width: '100%', height: '300px' }}
            />
            <div className="data-table-wrap">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>{wfaLabelWithHelp(wf('資產', 'Asset'), 'asset')}</th>
                    <th>{wfaLabelWithHelp(wf('平均權重', 'Average Weight'), 'avg_weight')}</th>
                    <th>{wfaLabelWithHelp(wf('活躍視窗', 'Active Windows'), 'active_windows')}</th>
                    <th>{wfaLabelWithHelp(wf('貢獻', 'Contribution'), 'contribution')}</th>
                  </tr>
                </thead>
                <tbody>
                  {portfolioAssetSummary.map((item) => (
                    <tr key={item.asset}>
                      <td>{assetLabel(item.asset)}</td>
                      <td>{formatPercentPrecise(item.mean_avg_weight)}</td>
                      <td>{item.active_windows ?? '-'}</td>
                      <td>{formatPercentPrecise(item.return_contribution)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
          {portfolioContributionWindows.length ? (
            <div className="data-table-wrap" style={{ marginTop: '1rem' }}>
              <table className="data-table">
                <thead>
                  <tr>
                    <th>{wfaLabelWithHelp(wf('視窗', 'Window'), 'window')}</th>
                    <th>{wf('策略', 'Strategy')}</th>
                    <th>{wfaLabelWithHelp(wf('主要配置', 'Top Allocation'), 'top_allocation')}</th>
                    <th>{wfaLabelWithHelp(wf('主要貢獻', 'Top Contribution'), 'top_contribution')}</th>
                    <th>{wfaLabelWithHelp(wf('平均曝險', 'Average Exposure'), 'avg_exposure')}</th>
                    <th>{wfaLabelWithHelp(wf('活躍再平衡', 'Active Rebalances'), 'active_rebalances')}</th>
                    <th>{wfaLabelWithHelp(wf('風控門檻', 'Risk Gates'), 'risk_gates')}</th>
                  </tr>
                </thead>
                <tbody>
                  {portfolioAllocationWindows.map((window) => {
                    const contributionWindow = portfolioContributionWindows.find((item) => item.window_id === window.window_id)
                    const topWeights = [...(window.weights || [])]
                      .sort((left, right) => Math.abs(Number(right.avg_weight || 0)) - Math.abs(Number(left.avg_weight || 0)))
                      .slice(0, 3)
                      .map((item) => `${assetLabel(item.asset)} ${formatPercentPrecise(item.avg_weight)}`)
                      .join(' | ')
                    const topContributions = [...(contributionWindow?.contributions || [])]
                      .sort((left, right) => Math.abs(Number(right.return_contribution || 0)) - Math.abs(Number(left.return_contribution || 0)))
                      .slice(0, 3)
                      .map((item) => `${assetLabel(item.asset)} ${formatPercentPrecise(item.return_contribution)}`)
                      .join(' | ')
                    return (
                      <tr key={window.window_id}>
                        <td>{window.window_id}</td>
                        <td><span className="mosaic-private-text" data-private-strategy>{mosaic ? wf('已遮罩', 'Hidden') : comboLabel(window.semantic_combo || {}, language)}</span></td>
                        <td>{topWeights || '-'}</td>
                        <td>{topContributions || '-'}</td>
                        <td>{formatPercentPrecise(window.avg_exposure)}</td>
                        <td>{window.active_rebalance_count ?? '-'}</td>
                        <td>{window.risk_gate_event_count ?? 0}</td>
                      </tr>
                    )
                  })}
                </tbody>
              </table>
            </div>
          ) : null}
        </SectionCard>
      ) : null}

      {!isRollingValidation && Array.isArray(query.data?.cluster_summary?.clusters) && query.data.cluster_summary.clusters.length ? (
        <SectionCard title={t('wfa.parameterFamilySummary')} subtitle={t('wfa.parameterFamilySubtitle')}>
          <div className="data-table-wrap family-summary-wrap">
            <table className="data-table family-summary-table">
              <thead>
                <tr>
                  <th>{wfaLabelWithHelp(t('wfa.family'), 'family')}</th>
                  <th className="wfa-number">{wfaLabelWithHelp(wf('獨立參數組', 'Unique Sets'), 'unique_sets')}</th>
                  <th className="wfa-number">{isRollingValidation ? wf('驗證視窗', 'Validated windows') : wfaLabelWithHelp(t('wfa.selectedWindows'), 'selected_windows')}</th>
                  <th>{wfaLabelWithHelp(wf('代表組合', 'Representative Set'), 'representative_set')}</th>
                  <th className="wfa-number">{wfaLabelWithHelp(wf('平均 OOS 夏普', 'Avg OOS Sharpe'), 'avg_oos_sharpe')}</th>
                  <th className="wfa-number">{wfaLabelWithHelp(wf('平均 OOS 卡瑪', 'Avg OOS Calmar'), 'avg_oos_calmar')}</th>
                  <th className="wfa-number">{wfaLabelWithHelp(isOosRatioLabel, 'average_oos_is')}</th>
                  <th className="wfa-number">
                    {wf('穩定度', 'Stability')}
                    <InfoHint
                      side="left"
                      label={wf('族群穩定度', 'Family Stability')}
                      body={wf('穩定度是同一族群內參數組平均樣本外(OOS)指標的標準差。數值越低，代表族群成員表現越接近；只有一組參數時會顯示 0.000。', 'Stability is the standard deviation of mean OOS metrics within the same parameter family. Lower values mean family members behave more similarly; a single parameter set displays 0.000.')}
                    />
                  </th>
                </tr>
              </thead>
              <tbody>
                {(query.data.cluster_summary.clusters || []).map((cluster: any) => (
                  <tr key={cluster.cluster_id}>
                    <td>{cluster.cluster_id}</td>
                    <td className="wfa-number">{cluster.unique_set_count ?? cluster.size}</td>
                    <td className="wfa-number">{cluster.selected_window_count ?? '-'}</td>
                    <td><span className="mosaic-private-text" data-private-strategy>{mosaic ? wf('已遮罩', 'Hidden') : comboLabel(cluster.representative_params || {}, language)}</span></td>
                    <td className="wfa-number">{cluster.mean_oos_sharpe?.toFixed?.(2) ?? '-'}</td>
                    <td className="wfa-number">{cluster.mean_oos_calmar?.toFixed?.(2) ?? '-'}</td>
                    <td className="wfa-number">{cluster.mean_oos_is_ratio?.toFixed?.(2) ?? '-'}</td>
                    <td className="wfa-number">{cluster.stability_std?.toFixed?.(2) ?? '-'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </SectionCard>
      ) : null}

      {groupedCombos.length > 0 && <SectionCard title={isRollingValidation ? wf('固定策略', 'Fixed policy') : t('wfa.isParameterSets')} subtitle={wf('列出各視窗實際使用的參數。可用「顯示視窗」查看對應結果。', 'Parameters used in each window. Select “Show windows” to view the corresponding results.')}>
        <div className="data-table-wrap wfa-table-wrap">
          <table className="data-table wfa-table">
            <thead>
                <tr>
                  <th>{wfaLabelWithHelp(wf('語義組合', 'Semantic Set'), 'semantic_set')}</th>
                  <th>{wfaLabelWithHelp(t('wfa.family'), 'family')}</th>
                  <th>{wfaLabelWithHelp(t('wfa.selectionEvidence'), 'selection_evidence')}</th>
                  <th className="wfa-number">{wfaLabelWithHelp(t('wfa.selectedWindows'), 'selected_windows')}</th>
                  <th className="wfa-number">{metricLabelWithHelp(averageIsMetricLabel)}</th>
                  <th className="wfa-number">{metricLabelWithHelp(averageOosMetricLabel)}</th>
                  <th className="wfa-number">{metricLabelWithHelp(wf('樣本外(OOS) > 0', 'OOS > 0'), oosPositiveHelpBody)}</th>
                  <th className="wfa-number">{wfaLabelWithHelp(t('wfa.worstOos'), 'worst_oos')}</th>
                  {totalRiskGateEvents > 0 ? <th className="wfa-number">{wfaLabelWithHelp(t('wfa.riskGates'), 'risk_gates')}</th> : null}
                  <th className="wfa-number">{wfaLabelWithHelp(t('wfa.robustScore'), 'robust_score')}</th>
                  <th>
                    {t('wfa.reviewResult')}
                    <InfoHint
                      side="left"
                      label={t('wfa.reviewResult')}
                      body={wf('通過代表該組被選參數符合目前前向分析(WFA)判定門檻；需檢視代表至少一個門檻需要人工判讀。候選診斷不會用於此判斷。', 'Pass means the selected parameter set meets the current WFA verdict gates; Needs Review means at least one gate needs manual interpretation. Candidate diagnostics are not used for this verdict.')}
                    />
                  </th>
                  <th>{wfaLabelWithHelp(t('wfa.windows'), 'windows_action', 'left')}</th>
              </tr>
            </thead>
            <tbody>
                {groupedCombos.map((group) => (
                  <Fragment key={group.comboKey}>
                    <tr key={group.comboKey}>
                      <td>
                        <div className="mosaic-private-text" data-private-strategy>{mosaic ? wf('已遮罩', 'Hidden') : group.comboLabel}</div>
                      </td>
                      <td>{group.clusterId !== null && group.clusterId !== undefined ? group.clusterId : '-'}</td>
                      <td>{isRollingValidation ? wf('固定策略，沒有排名', 'Fixed policy; no ranking') : selectionEvidenceLabel(group.inclusionReason, language)}</td>
                      <td className="wfa-number">{group.selectedWindowCount ?? group.rows.length}</td>
                      <td className="wfa-number">{(selectedMetricFamily === 'sharpe' ? group.avg_is_sharpe : group.avg_is_calmar)?.toFixed?.(2) ?? '-'}</td>
                    <td className="wfa-number">{(selectedMetricFamily === 'sharpe' ? group.avg_oos_sharpe : group.avg_oos_calmar)?.toFixed?.(2) ?? '-'}</td>
                    <td className="wfa-number">{formatPercent(group.rows.length ? group.rows.filter((row) => {
                      const value = row[oosKey]
                      return typeof value === 'number' && Number.isFinite(value) && value > 0
                    }).length / group.rows.length : null)}</td>
                    <td className="wfa-number">{formatMetric(group.rows.map((row) => row[oosKey]).filter((value): value is number => typeof value === 'number' && Number.isFinite(value)).reduce<number | null>((worst, value) => worst === null || value < worst ? value : worst, null))}</td>
                    {totalRiskGateEvents > 0 ? (
                      <td className="wfa-number">{group.rows.reduce((sum, row) => sum + (Number(row.oos_risk_gate_event_count || 0) || 0), 0)}</td>
                    ) : null}
                    <td className="wfa-number">{group.robust_score?.toFixed?.(2) ?? '-'}</td>
                    <td>
                      {group.accepted ? t('wfa.pass') : group.acceptanceReasons.length ? t('wfa.needsReview') : '-'}
                      <InfoHint
                        side="left"
                        label={group.accepted ? t('wfa.pass') : t('wfa.needsReview')}
                        body={
                          group.accepted
                            ? wf('此組參數通過目前前向分析(WFA)的「被選中最佳組合(selected-optimum)」門檻。', 'This parameter set passes the current WFA selected-optimum gates.')
                            : group.acceptanceReasons.length
                              ? group.acceptanceReasons.map((reason) => reviewReasonLabel(reason, language)).join(' ')
                              : wf('此組沒有可用的判定門檻結果。', 'This set has no available verdict-gate result.')
                        }
                      />
                    </td>
                    <td>
                      <div className="inline-actions">
                        <button
                          className="inline-action-button inline-action-button-compact"
                          onClick={() => toggleExpanded(group.comboKey)}
                        >
                          {expandedComboKeys.includes(group.comboKey) ? t('wfa.hideWindows') : t('wfa.showWindows')}
                        </button>
                      </div>
                    </td>
                  </tr>
                  {expandedComboKeys.includes(group.comboKey) ? (
                    <tr key={`${group.comboKey}-detail`} className="detail-row">
                        <td colSpan={totalRiskGateEvents > 0 ? 12 : 11}>
                        <div className="nested-table-wrap">
                          <table className="data-table nested-table">
                            <thead>
                              <tr>
                                <th>{wfaLabelWithHelp(t('wfa.window'), 'window')}</th>
                                <th>{wfaLabelWithHelp(t('wfa.train'), 'train')}</th>
                                <th>{wfaLabelWithHelp(t('wfa.test'), 'test')}</th>
                                <th>{metricLabelWithHelp(isMetricLabel)}</th>
                                <th>{metricLabelWithHelp(oosMetricLabel)}</th>
                                <th>{wf('最大回撤', 'Max drawdown')}</th>
                                <th>{wf('平倉數', 'Closed trades')}</th>
                                <th>{wf('獲利筆數', 'Winning trades')}</th>
                                <th>{wf('勝率', 'Win rate')}</th>
                                <th>{wf('獲利因子', 'Profit factor')}</th>
                                {totalRiskGateEvents > 0 ? <th>{wfaLabelWithHelp(t('wfa.riskGates'), 'risk_gates')}</th> : null}
                                {hasLinkedBacktests ? <th>{wfaLabelWithHelp(wf('完整回測', 'Full Backtest'), 'full_backtest', 'left')}</th> : null}
                              </tr>
                            </thead>
                            <tbody>
                              {group.rows.map((row, index) => (
                                <tr key={`${group.comboKey}-${row.window_id}-${index}`}>
                                  <td>{row.window_id}</td>
                                  <td>{row.train_start_date}{' -> '}{row.train_end_date}</td>
                                  <td>{row.test_start_date}{' -> '}{row.test_end_date}</td>
                                  <td>{(selectedMetricFamily === 'sharpe' ? row.is_sharpe : row.is_calmar)?.toFixed?.(2) ?? '-'}</td>
                                  <td>{(selectedMetricFamily === 'sharpe' ? row.oos_sharpe : row.oos_calmar)?.toFixed?.(2) ?? '-'}</td>
                                  <td>{formatPercent(row.oos_max_drawdown)}</td>
                                  <td>{row.oos_closed_trade_count ?? '-'}</td>
                                  <td>{row.oos_winning_trade_count ?? '-'}</td>
                                  <td>{formatPercent(row.oos_win_rate)}</td>
                                  <td>{formatMetric(row.oos_profit_factor)}</td>
                                  {totalRiskGateEvents > 0 ? <td>{row.oos_risk_gate_event_count ?? 0}</td> : null}
                                  {hasLinkedBacktests ? (
                                    <td>
                                      {row.linked_backtest?.run_id && row.linked_backtest?.backtest_id ? (
                                        <Link
                                          to="/metrics/backtests"
                                          search={{
                                            runId: row.linked_backtest.run_id,
                                            backtestId: row.linked_backtest.backtest_id,
                                          }}
                                          className="inline-action"
                                        >
                                          {wf('打開回測', 'Open Backtest')}
                                        </Link>
                                      ) : (
                                        <span className="muted">{wf('未輸出', 'Not exported')}</span>
                                      )}
                                    </td>
                                  ) : null}
                                </tr>
                              ))}
                            </tbody>
                          </table>
                        </div>
                      </td>
                    </tr>
                  ) : null}
                </Fragment>
              ))}
            </tbody>
          </table>
        </div>
      </SectionCard>}
    </div>
  )
}
