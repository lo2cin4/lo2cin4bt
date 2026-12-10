import { memberEmbed } from '../memberEmbed'
import {mergeMatrixCandidates,sortMatrixCandidates,matrixComparisonScale,comparisonNumber} from '../components/matrixComparison'
import {metricTone} from '../components/metricPresentation'
import {matrixCandidateDetail} from '../components/matrixCandidateDetail'
import {SelectedAccountBenchmark} from '../components/AccountBenchmark'
import type { ChangeEvent } from 'react'
import { useEffect, useMemo, useRef, useState } from 'react'
import { useMutation, useQuery } from '@tanstack/react-query'
import { useNavigate, useRouterState } from '../routing'

import { api } from '../api'
import {cashCycleValues} from '../components/SelectedCashCycles'
import {validCashPerformanceContext} from '../components/cashAnalysisContext'
import { makeChartLayout, plotConfig } from '../chartTheme'
import { useCopy } from '../i18n'
import { InfoHint } from '../components/InfoHint'
import { Plot, preloadPlotly } from '../components/LazyPlot'
import { MissingState } from '../components/MissingState'
import { SectionCard } from '../components/SectionCard'
import { SelectedReplayButton } from '../components/SelectedReplayButton'
import { useAppStore } from '../store'
import {
  noParameterReasonLabel as controlledNoParameterReasonLabel,
  operationErrorLabel,
  parameterAxisLabel,
  parameterLabel,
  reviewReasonLabel as controlledReviewReasonLabel,
  uiText,
} from '../uiVocabulary'

type CandidateDetailArtifact = { schema_version: string; contract_id: string; artifact_type: string; candidate_id: string; request_id: string; request_hash: string; content_hash: string; relative_path: string; byte_count: number; row_count: number; mapping_count?: number; terminal_decision_count?: number }
type CandidateDetailPayload = { schema_version: string; contract_id: string; run_id: string; candidate_id: string; artifact_run_id: string; status: string; artifact: CandidateDetailArtifact; validation: { descriptor_verified: boolean; content_hash_verified: boolean; schema_verified: boolean }; request_id: string; request_hash: string; result: Record<string, unknown>; timeline: Record<string, unknown>; bar_time_audit: Record<string, unknown> }
type CandidateDetailRow = { stream: string; row: Record<string, unknown> }
type HeatmapRow = { trade_outcome_basis?: string; backtest_id: string; label: string; params: Record<string, unknown>; sharpe?: number; sortino?: number | null; total_return?: number; cagr?: number; calmar?: number; max_drawdown?: number; profit_factor?: number | null; win_rate?: number | null; robust_score?: number; trade_count?: number | null; rebalance_count?: number | null; risk_gate_event_count?: number | null; exposure_time?: number; final_equity?: number | null; excess_return?: number | null; local_plateau_score?: number; strategy_id?: string; strategy_display_label?: string | null; date_range_start?: string; date_range_end?: string; candidate_detail_artifact?: CandidateDetailArtifact; Native_result_hash?:string; cash_trade_summary_context?:{run_id:string; candidate_id:string; native_result_hash:string; request_hash:string; source_bundle_id:string; source_content_hash:string; available:boolean; source_hashes:string[]} }
type ShortlistRow = { pre_review_status?: string; acceptance_basis?:string; semantic_combo?: Record<string, unknown>; sharpe?: number; select_default?: boolean; suggested_for_wfa?: boolean; rank: number; representative_type: string; label: string; params: Record<string, unknown>; source: string; robust_score?: number | null; mean_oos_sharpe?: number | null; oos_is_ratio?: number | null; stability_score?: number | null; cluster_id?: number | null; cluster_size?: number | null; local_plateau_score?: number | null; total_return?: number | null; cagr?: number | null; calmar?: number | null; trade_count?: number | null; rebalance_count?: number | null; risk_gate_event_count?: number | null; exposure_time?: number | null; final_equity?: number | null; excess_return?: number | null; max_drawdown?: number | null; profit_factor?: number | null; win_rate?: number | null; acceptance?: string; reason?: string; backtest_id: string; candidate_key?: string }
type ParameterImportanceRow = { parameter: string; importance: number; unique_values: number }
type ClusterSummaryRow = { metric_basis?: string; mean_sharpe?: number | null; cluster_id: number; size: number; representative_params: Record<string, unknown>; representative_combo_label?: string; mean_oos_sharpe?: number | null; stability_std?: number | null }
type StudySummary = { sampler: string; mode: string; objective: string; n_trials: number; n_startup_trials: number; completed_trials: number; pruned_trials: number; best_robust_score?: number | null; accepted_candidate_count?: number | null; cluster_count?: number | null; warnings?: string[] }
type AcceptanceConfig = { min_oos_is_ratio?: number | null; max_drawdown_floor?: number | null; min_profit_factor?: number | null; min_win_rate?: number | null; min_trade_count?: number | null }
type RankingConfig = { profile?: string; weights?: Record<string, number | null>; sort_priority?: string[] }
type RobustSelectionConfig = { enabled?: boolean; cluster_method?: string | null; top_n_candidates?: number | null; pick?: string | null }
type FutureLiveSearchConfig = { label?: string; source_filename?: string; config_path?: string; mode?: string | null; sampler?: string | null; n_trials?: number | null; n_startup_trials?: number | null; multivariate?: boolean | null; timeout_seconds?: number | null; note?: string | null; ranking?: RankingConfig; acceptance?: AcceptanceConfig; robust_selection?: RobustSelectionConfig }
type ParameterReviewTemplate = { name: string; acceptance?: AcceptanceConfig; ranking?: RankingConfig; updated_at?: string; is_default?: boolean }
type ParameterReviewTemplatePayload = { schema_version?: string; default_template_name?: string; templates?: ParameterReviewTemplate[] }
type HeatmapPayload = { run_id?: string; projection_readiness?: {trade_summary: string; research: string}; projection_authority?: {summary: string; canonical: string}; execution_counts?: {domain_count?:number;selected_count?:number;executed_count?:number}; rows: HeatmapRow[]; shortlist_rows: ShortlistRow[]; cluster_summary: ClusterSummaryRow[]; parameter_importance: ParameterImportanceRow[]; study_summary: StudySummary; objectives: string[]; param_axes: string[]; default_x_axis: string; default_y_axis: string; aggregation_modes: string[]; reduction_modes: string[]; axis_values: Record<string, Array<string | number>>; search_source_options: Array<{ id: string; label: string }>; default_search_source: string; ml_search_status: string; selected_representative_mode: string; availability?: string; reason?: string; source_row_count?: number; result_type?: string; artifact_type?: string; plateau_summary?: { top_cells?: Array<Record<string, unknown>> }; future_live_search_config?: FutureLiveSearchConfig; ranking_config?: RankingConfig; pre_review_acceptance_config?: AcceptanceConfig; strategy_summary?: { asset_label?: string; display_label?: string } }
type SelectedHeatmapCell = { x: string; y: string }

const formatLabel = (value: string) => value.replace(/_/g, ' ').replace(/\b\w/g, (char) => char.toUpperCase())
const displayLabel = (value: string | undefined | null, language: string = 'zh-Hant') => {
  const raw = String(value || '').trim()
  const normalized = raw.toLowerCase().replace(/[\s-]+/g, '_')
  const zhLabels: Record<string, string> = {
    completed: '已完成', running: '執行中', failed: '失敗', pending: '等待中',
    single_objective: '單一目標', multi_objective: '多目標', balanced: '平衡',
    stability_first: '優先穩定度', performance_first: '優先表現', drawdown_aware: '回撤敏感',
    median: '中位數', mean: '平均值', best: '最佳值', worst: '最差值', std: '標準差',
    fixed: '手動固定', top_n_median: '高排名中位數', cluster_median: "群組中位數",
    robust_score: '回測內綜合評分', total_return: '總報酬', cagr: '年化報酬', max_drawdown: '最大回撤',
    excess_return: '超額報酬', win_rate: '勝率', exposure_time: '曝險時間', profit_factor: '獲利因子',
    trade_count: '交易數', rebalance_count: '再平衡數', local_plateau_score: '穩定區分數',
    mean_oos_sharpe: '平均 OOS 夏普比率', oos_is_ratio: 'OOS / IS 比率', sharpe: '夏普比率', sortino: 'Sortino 比率', calmar: '卡瑪比率',
    all_existing_results: '全部已完成結果', accepted_candidates: '符合回測內條件',
    optuna_suggested_candidates: '模型建議參數組合', table_only_single_axis: '單軸表格檢視',
    single_axis_table_only: '單軸表格檢視', single_axis_table: '單軸表格檢視',
    single_axis_parameter_review: '單軸參數檢視', post_run_review: '回測後檢視', not_applicable: '不適用',
  }
  const enLabels: Record<string, string> = {
    completed: 'Completed', running: 'Running', failed: 'Failed', pending: 'Pending',
    single_objective: 'Single Objective', multi_objective: 'Multi Objective', balanced: 'Balanced',
    stability_first: 'Stability First', performance_first: 'Performance First', drawdown_aware: 'Drawdown Aware',
    median: 'Median', mean: 'Mean', best: 'Best', worst: 'Worst', std: 'Standard Deviation',
    fixed: 'Manual Fixed', top_n_median: 'Top-N Median', cluster_median: 'Cluster Median',
    robust_score: 'In-sample composite score', total_return: 'Total Return', cagr: 'CAGR', max_drawdown: 'Max Drawdown',
    excess_return: 'Excess Return', win_rate: 'Win Rate', exposure_time: 'Exposure Time', profit_factor: 'Profit Factor',
    trade_count: 'Trade Count', rebalance_count: 'Rebalance Count', local_plateau_score: 'Plateau Score',
    mean_oos_sharpe: 'Mean OOS Sharpe', oos_is_ratio: 'OOS / IS Ratio', sharpe: 'Sharpe', sortino: 'Sortino', calmar: 'Calmar',
    all_existing_results: 'All Completed Results', accepted_candidates: 'Meets In-Sample Conditions',
    optuna_suggested_candidates: 'Suggested Candidates', table_only_single_axis: 'Single-Axis Table View',
    single_axis_table_only: 'Single-Axis Table View', single_axis_table: 'Single-Axis Table View',
    single_axis_parameter_review: 'Single-Axis Parameter Review', post_run_review: 'Post-Run Review',
    not_applicable: 'Not applicable',
  }
  const labels = language === 'zh-Hant' ? zhLabels : enLabels
  return labels[normalized] || parameterLabel(raw, language as any)
}
const asNumber = (value: unknown): number | null => { if (typeof value === 'number' && Number.isFinite(value)) return value; if (typeof value === 'string' && value.trim()) { const parsed = Number(value); return Number.isFinite(parsed) ? parsed : null } return null }
const formatMetric = (value: unknown, digits = 2) => { const numeric = asNumber(value); if (numeric === null) return '—'; if (!Number.isFinite(numeric)) return 'inf'; return numeric.toFixed(digits) }
const formatInteger = (value: unknown) => { const numeric = asNumber(value); if (numeric === null) return '—'; return String(Math.round(numeric)) }
const formatPercentMetric = (value: unknown, digits = 2) => { const numeric = asNumber(value); if (numeric === null) return '—'; return `${(numeric * 100).toFixed(digits)}%` }
const PERCENT_OBJECTIVES = new Set(['total_return', 'cagr', 'max_drawdown', 'excess_return', 'win_rate', 'exposure_time'])
const asNullableNumber = (value: string) => {
  const trimmed = value.trim()
  if (!trimmed) return null
  const parsed = Number(trimmed)
  return Number.isFinite(parsed) ? parsed : null
}
const formatInputNumber = (value: number | null | undefined, digits = 2) => {
  const numeric = asNumber(value)
  if (numeric === null) return ''
  const rounded = Number(numeric.toFixed(digits))
  return Number.isInteger(rounded) ? String(rounded) : String(rounded)
}
const formatPercentInput = (value: number | null | undefined) => {
  const numeric = asNumber(value)
  if (numeric === null) return ''
  return formatInputNumber(numeric * 100, 2)
}
const formatDrawdownPercentInput = (value: number | null | undefined) => {
  const numeric = asNumber(value)
  if (numeric === null) return ''
  return formatInputNumber(Math.abs(numeric) * 100, 2)
}
const parsePercentToRatio = (value: string) => {
  const parsed = asNullableNumber(value)
  return parsed === null ? null : parsed / 100
}
const parseDrawdownPercentToFloor = (value: string) => {
  const parsed = asNullableNumber(value)
  return parsed === null ? null : -Math.abs(parsed / 100)
}

const formatParams = (params: Record<string, unknown> | undefined) => !params || !Object.keys(params).length ? '-' : Object.entries(params).map(([key, value]) => `${key}=${String(value)}`).join(' | ')
const detailRowJson = (row: CandidateDetailRow) => JSON.stringify(row.row, null, 2)
const mostFrequentValue = (values: unknown[]) => {
  const counts = new Map<string, { raw: unknown; count: number }>()
  values.forEach((value) => {
    if (value === null || value === undefined || value === '') return
    const key = String(value)
    const existing = counts.get(key)
    if (existing) existing.count += 1
    else counts.set(key, { raw: value, count: 1 })
  })
  return [...counts.values()].sort((left, right) => right.count - left.count)[0]?.raw
}
const medianValue = (values: unknown[]) => {
  const numeric = values.map((value) => asNumber(value)).filter((value): value is number => value !== null).sort((left, right) => left - right)
  if (numeric.length) {
    const mid = Math.floor(numeric.length / 2)
    return numeric.length % 2 ? numeric[mid] : numeric[mid - 1]
  }
  return mostFrequentValue(values)
}
const aggregate = (values: number[], mode: string) => { if (!values.length) return null; const sorted = [...values].sort((left, right) => left - right); if (mode === 'mean') return sorted.reduce((sum, value) => sum + value, 0) / sorted.length; if (mode === 'best') return sorted[sorted.length - 1]; if (mode === 'worst') return sorted[0]; if (mode === 'std') { const mean = sorted.reduce((sum, value) => sum + value, 0) / sorted.length; return Math.sqrt(sorted.reduce((sum, value) => sum + (value - mean) ** 2, 0) / sorted.length) } if (mode === 'median') { const mid = Math.floor(sorted.length / 2); return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2 } return sorted.reduce((sum, value) => sum + value, 0) / sorted.length }
const shortlistKey = (row: ShortlistRow) => `${row.representative_type}:${row.backtest_id}`
const displayRepresentativeType = (value: string, language = 'zh-Hant') => {
  const normalized = String(value || '').trim().toLowerCase()
  if (normalized === 'top trial') return language === 'zh-Hant' ? '綜合評分最高' : 'Highest Composite Score'
  if (normalized === 'cluster median') return language === 'zh-Hant' ? "群組中位" : 'Cluster Median'
  if (normalized === 'plateau center') return language === 'zh-Hant' ? '穩定區代表' : 'Stable-region representative'
  if (normalized === 'plateau edge') return language === 'zh-Hant' ? '穩定區邊緣' : 'Plateau Edge'
  return displayLabel(String(value || (language === 'zh-Hant' ? '參數組合' : 'candidate')), language)
}
const displaySourceLabel = (value: string, derivedFromExistingResults: boolean, language = 'zh-Hant') => {
  const normalized = String(value || '').trim().toLowerCase()
  if (normalized === 'optuna') return derivedFromExistingResults ? (language === 'zh-Hant' ? '排名' : 'Ranking') : (language === 'zh-Hant' ? '搜尋' : 'Search')
  if (normalized === 'cluster') return language === 'zh-Hant' ? "群組分析" : 'Clustering'
  if (normalized === 'heatmap plateau') return language === 'zh-Hant' ? '穩定參數區分析' : 'Plateau Analysis'
  return displayLabel(String(value || 'analysis'), language)
}
const representativeMarkerTone = (value: string) => {
  const normalized = value.toLowerCase()
  if (normalized.includes('top ranked')) return 'marker-top-trial'
  if (normalized.includes('cluster median')) return 'marker-cluster-median'
  if (normalized.includes('cluster top-ranked')) return 'marker-cluster-center'
  if (normalized.includes('top plateau')) return 'marker-plateau-center'
  if (normalized.includes('next plateau')) return 'marker-plateau-edge'
  return 'marker-generic'
}
const formatAnalystNote = (value: string | undefined, language = 'zh-Hant') => {
  if (!value) return language === 'zh-Hant' ? '分析備註：尚未記錄檢視備註。' : 'Analyst note: no review note was recorded.'
  const normalized = value.replace(/_/g, ' ').trim()
  if (normalized === 'meets acceptance gates') return language === 'zh-Hant' ? '分析備註：已通過目前接受門檻，可以進入前向分析 (WFA) 檢視。' : 'Analyst note: this candidate meets the current acceptance gates and is ready for WFA review.'
  if (normalized === 'review borderline metrics') return language === 'zh-Hant' ? '分析備註：表現值得留意，但仍需要人工檢視。' : 'Analyst note: metrics are borderline and need manual review.'
  if (normalized === 'below threshold') return language === 'zh-Hant' ? '分析備註：未達目前接受門檻，暫時不應優先處理。' : 'Analyst note: this candidate is below the current acceptance threshold.'
  return controlledReviewReasonLabel(value, language as any)
}
const searchSourceCopy = (value: string | undefined, language = 'zh-Hant') => {
  const normalized = String(value || '').toLowerCase()
  if (normalized === 'optuna_suggested_candidates') return language === 'zh-Hant' ? '只顯示模型建議的參數組合。' : 'Shows only model-suggested candidates.'
  if (normalized === 'accepted_candidates') return language === 'zh-Hant' ? '只顯示目前通過接受門檻的參數組合。' : 'Shows only candidates that pass the current acceptance gates.'
  return language === 'zh-Hant' ? '顯示完整結果集；需要最完整的參數背景時使用。' : 'Shows the full result set when you need the broadest parameter context.'
}
const describeReductionMode = (mode: string, language = 'zh-Hant') => {
  const normalized = String(mode || '').toLowerCase()
  if (normalized === 'fixed') return language === 'zh-Hant' ? '由你手動指定非 X/Y 軸參數。' : 'Manually choose non-X/Y parameters.'
  if (normalized === 'top_n_median') return language === 'zh-Hant' ? '其餘參數採用排名靠前設定的中位數。' : 'Other parameters use the median of top-ranked rows.'
  if (normalized === 'cluster_median') return language === 'zh-Hant' ? "其餘參數採用群組代表設定的中位數。" : 'Other parameters use median values across the cluster representatives.'
  return language === 'zh-Hant' ? '繪製二維熱圖前，自動固定其餘參數。' : 'Automatically fixes other parameters before projecting to a two-dimensional heatmap.'
}
const formatGateChip = (label: string, value: unknown, language = 'zh-Hant') =>
  value === null || value === undefined || value === ''
    ? `${label}: ${uiText(language as any, 'disabled_by_config')}`
    : `${label}: ${typeof value === 'number' ? formatMetric(value, 3) : String(value)}`
const buildSelectionRationale = (row: ShortlistRow, derivedFromExistingResults: boolean, language = 'zh-Hant') => {
  const normalized = String(row.representative_type || '').trim().toLowerCase()
  const sourceLabel = displaySourceLabel(row.source, derivedFromExistingResults, language)
  if (normalized === 'top trial') return language === 'zh-Hant' ? "在目前檢視結果中，經穩定度與穩定參數區加權後的綜合分數最高。" : "The highest composite score among the current results, after stability, plateau and drawdown adjustments."
  if (normalized === 'cluster median') return language === 'zh-Hant' ? `第 ${row.cluster_id ?? '-'} 個相似參數群組的代表，組內有 ${row.cluster_size ?? '-'} 個相似結果。` : `Representative of similar parameter group ${row.cluster_id ?? '-'}, containing ${row.cluster_size ?? '-'} similar results.`
  if (normalized === 'plateau center') return language === 'zh-Hant' ? '代表附近參數表現接近的區域，按保存的穩定區分數選出。' : 'This candidate has the strongest plateau score and represents the most stable local region.'
  if (normalized === 'plateau edge') return language === 'zh-Hant' ? '檢查穩定區邊緣的參數表現。' : 'This plateau-edge candidate is kept to test whether performance still holds near the stable-region boundary.'
  if (row.reason) return formatAnalystNote(row.reason, language)
  if (derivedFromExistingResults) return language === 'zh-Hant' ? '已完成回測的參數組合，可比較結果；獨立前向分析 (WFA) 須另行檢查。' : 'A completed parameter backtest available for comparison; independent Walk-Forward Analysis (WFA) requires a separate check.'
  return language === 'zh-Hant' ? `由${sourceLabel}選入目前前向分析 (WFA) 檢視池。` : `Selected into the current WFA review pool by ${sourceLabel}.`
}
const extractAssetLabelFromRunLabel = (value: unknown) => {
  const raw = String(value || '').trim()
  if (!raw) return ''
  const parts = raw.split('|').map((part) => part.trim()).filter(Boolean)
  const ignoredTokens = new Set([
    'BACKTEST',
    '回測',
    'WALK-FORWARD',
    'WALK FORWARD',
    '前向分析',
    '前向分析 (WFA)',
    'FACTOR ANALYSIS',
    '因子分析',
    'PREDICTOR ANALYSIS',
    'PRICE',
    '價格',
    'CALENDAR',
    '日曆',
    'FACTOR',
    '因子',
    'PARAMETER MATRIX',
    '參數矩陣',
    'SINGLE BACKTEST',
    '單次回測',
    'PORTFOLIO',
    '投資組合',
    'SUMMARY',
    '摘要',
  ])
  const isDateToken = (part: string) => /^20\d{2}[-_]\d{2}[-_]\d{2}$|^20\d{6}$/.test(part)
  const isAssetToken = (part: string) => /^[A-Z0-9]+(?:[-_/][A-Z0-9]+)*$/.test(part) && /[A-Z]/.test(part)
  for (const part of parts) {
    const upper = part.toUpperCase()
    if (isDateToken(part) || ignoredTokens.has(upper) || upper.startsWith('RUN ') || upper.startsWith('CFG ')) continue
    if (isAssetToken(upper)) return upper.replace(/\//g, '-')
  }
  const matches = raw.toUpperCase().match(/\b[A-Z0-9]{2,12}(?:[-_/][A-Z0-9]{2,12})*\b/g) || []
  for (const token of matches) {
    if (!ignoredTokens.has(token) && !isDateToken(token)) return token.replace(/\//g, '-')
  }
  return ''
}
const inferDatasetLabel = (rows: HeatmapRow[], language = 'zh-Hant') => {
  const row = rows[0]
  const assetLabel = extractAssetLabelFromRunLabel(row?.strategy_display_label)
    || extractAssetLabelFromRunLabel(row?.label)
    || extractAssetLabelFromRunLabel(row?.strategy_id)
  if (assetLabel) return assetLabel
  const strategyId = String(row?.strategy_id || '').trim()
  if (strategyId) {
    const firstToken = strategyId.split(/[_-]/)[0]
    if (firstToken) return firstToken.toUpperCase()
  }
  return language === 'zh-Hant' ? '目前回測' : 'Current Run'
}
const formatDateRangeLabel = (start: unknown, end: unknown, language = 'zh-Hant') => {
  const left = String(start || '')
  const right = String(end || '')
  if (left && right) return `${left} | ${right}`
  if (left) return left
  if (right) return right
  return language === 'zh-Hant' ? '日期範圍未提供' : 'Date range unavailable'
}
const isExistingResultsReview = (payload?: HeatmapPayload) =>
  !!payload?.study_summary?.warnings?.includes('study_summary_derived_from_existing_results')
  || payload?.study_summary?.sampler === 'post_run_review'

function formatNoParameterReason(reason: string | undefined, language: string) {
  return controlledNoParameterReasonLabel(reason, language as any)
}

function parameterExecutionSummary(payload: HeatmapPayload, language: string): string {
  const executed = payload.rows.length
  const domain = payload.execution_counts?.domain_count
  const choices = typeof domain === 'number' && Number.isSafeInteger(domain) && domain >= executed ? domain : null
  return language === 'zh-Hant'
    ? `已完成 ${executed.toLocaleString(language)} 組${choices === null ? '' : `／設定範圍 ${choices.toLocaleString(language)} 組`}`
    : `${executed.toLocaleString(language)} completed${choices === null ? '' : ` / ${choices.toLocaleString(language)} configured combinations`}`
}

function clusterMetricHelp(row: ShortlistRow, language = 'zh-Hant') {
  if (row.cluster_id === null || row.cluster_id === undefined) {
    return language === 'zh-Hant'
      ? "此參數組合目前未歸入相似參數群組；只有進入參數群組後才會顯示群組編號與大小。"
      : "This result has not been grouped with similar parameter sets; its group number and size are unavailable."
  }
  return language === 'zh-Hant'
    ? `群組編號區分相似的參數組；大小是其中的結果數。第 ${row.cluster_id} 組有 ${row.cluster_size ?? '-'} 個相似結果。`
    : `Group ID identifies similar parameter sets; size is the number of results in the group. Group ${row.cluster_id} has ${row.cluster_size ?? '-'} similar results.`
}

function ExecutedMatrixTradeSummary({runId,row,zh,resultType}:{runId:string;row:HeatmapRow;zh:boolean;resultType?:string}) {
  const perpetual=resultType==='usdt_perpetual',cash=resultType==='cash_ledger_only' || resultType==='cash_spot'
  const context=row.cash_trade_summary_context, count=row.trade_count, win=row.win_rate, pf=row.profit_factor
  const digest=(value:unknown):value is string => typeof value==='string' && /^[a-f0-9]{64}$/.test(value)
  const ready=!!(cash && context?.available===true && context.run_id===runId && context.candidate_id===row.backtest_id
    && digest(context.native_result_hash) && context.native_result_hash===row.Native_result_hash && digest(context.request_hash)
    && digest(context.source_content_hash) && context.source_bundle_id==='mdbv3-sha256-'+context.source_content_hash
    && Array.isArray(context.source_hashes) && context.source_hashes.length>0 && context.source_hashes.every(hash=>/^sha256:[a-f0-9]{64}$/.test(hash))
    && Number.isSafeInteger(count) && typeof count==='number' && count>=0
    && (win===null || typeof win==='number' && Number.isFinite(win) && win>=0 && win<=1)
    && (pf===null || typeof pf==='number' && Number.isFinite(pf) && pf>=0)
    && (count!==0 || win===null && pf===null))
  const query=useQuery({queryKey:['backtest-detail',runId,row.backtest_id],
    queryFn:({signal})=>api.backtestDetail(runId,row.backtest_id,signal),enabled:perpetual || cash && !ready,...MATRIX_QUERY_OPTS})
  const overview=useQuery({queryKey:['metrics-overview',runId],queryFn:({signal})=>api.metricsOverview(runId,signal),enabled:cash && !ready,...MATRIX_QUERY_OPTS})
  const detail=query.data
  const verified=cash && validCashPerformanceContext(detail,overview.data,runId,row.backtest_id)
  const analysis=useQuery({queryKey:['cash-analysis-summary',runId,row.backtest_id,detail?.native_result_hash,detail?.request_hash,detail?.source_content_hash],
    queryFn:({signal})=>api.cashAnalysisSummary(runId,row.backtest_id,signal),enabled:verified && !ready,...MATRIX_QUERY_OPTS})
  const noCompletedTrades = <>— <InfoHint label={zh?'勝率與獲利因子':'Win rate and profit factor'} body={zh?'沒有已平倉交易，勝率及獲利因子暫不適用。':'There are no completed trades; win rate and profit factor do not apply yet.'} /></>
  if(cash){
    if(ready)return count===0 ? noCompletedTrades : <>{formatPercentMetric(win)} / {formatMetric(pf)}</>
    if(query.isFetching || overview.isFetching || analysis.isFetching)return <span className="inline-loading">{zh?'載入交易統計…':'Loading trade statistics…'}</span>
    const values=cashCycleValues(detail,overview.data,analysis.data,runId,row.backtest_id)
    if(query.error || overview.error || analysis.error || !values)return <>{zh?'交易統計暫不可用':'Trade statistics are unavailable'}</>
    if(values.count===0)return noCompletedTrades
    return <>{formatPercentMetric(values.win)} / {formatMetric(values.pf)}</>
  }
  if(!perpetual)return row.win_rate==null && row.profit_factor==null
    ? <>{zh?'回測詳情查看交易品質':'See backtest detail for trade quality'}</>
    : <>{formatPercentMetric(row.win_rate)} / {formatMetric(row.profit_factor)}</>
  if(query.isFetching)return <span className="inline-loading">{zh?'載入交易統計…':'Loading trade statistics…'}</span>
  const summary=detail?.run_id===runId && detail?.backtest_id===row.backtest_id && detail?.result_type==='usdt_perpetual'
    ? detail.summary?.trade_summary : null
  if(query.error || !summary?.available)return <>{zh?'交易統計暫不可用':'Trade statistics are unavailable'}</>
  if(summary.completed_count===0)return noCompletedTrades
  return <>{formatPercentMetric(summary.completed_cycle_win_rate)} / {formatMetric(summary.profit_factor)}</>
}

function executedVaryingAxes(payload: HeatmapPayload): string[] {
  return [...new Set(payload.param_axes || [])].filter(axis => {
    const values = payload.rows.map(row => row.params?.[axis]).filter(value =>
      typeof value === 'number' ? Number.isFinite(value) : typeof value === 'string' ? value.trim() !== '' : typeof value === 'boolean')
    return new Set(values.map(value => JSON.stringify(value))).size >= 2
  })
}

function requiresParameterTable(payload?: HeatmapPayload): boolean {
  if (!payload) return false
  if (payload.availability === 'table_only_single_axis' || payload.availability === 'selected_candidates_table' || payload.rows.length <= 1) return true
  return executedVaryingAxes(payload).length < 2
}

const MATRIX_QUERY_OPTS = { staleTime: 60000, gcTime: 0, retry: false } as const
const MATRIX_RESULTS_QUERY = { ...MATRIX_QUERY_OPTS, gcTime: MATRIX_QUERY_OPTS.staleTime } as const

function chooseMatrixObjective(payload: HeatmapPayload, preferred: string): string {
  const objectives = payload.objectives || []
  const hasValue = (key: string) => objectives.includes(key) && payload.rows.some(row => {
    const value = (row as unknown as Record<string, unknown>)[key]
    return typeof value === 'number' && Number.isFinite(value)
  })
  return [preferred, payload.study_summary?.objective, 'total_return', ...objectives]
    .find((key): key is string => typeof key === 'string' && hasValue(key))
    || (objectives.includes(preferred) ? preferred : objectives[0]) || 'robust_score'
}

export function ParameterMatrixPage() {
  const [comparisonDirection,setComparisonDirection]=useState<'asc'|'desc'>('desc')
  const [comparisonFilter,setComparisonFilter]=useState<'all'|'selected'>('all')
  const [showAllResults,setShowAllResults]=useState(false)
  const navigate = useNavigate()
  const search = useRouterState({ select: (state) => state.location.search }) as Record<string, string | undefined>
  const mosaic = useAppStore((state) => state.shareMosaicMode) || search.captureMosaic === '1'
  const selectedMetricsRunId = useAppStore((state) => state.selectedMetricsRunId)
  const setSelectedMetricsRunId = useAppStore((state) => state.setSelectedMetricsRunId)
  const searchSource = useAppStore((state) => state.parameterMatrixSearchSource)
  const setSearchSource = useAppStore((state) => state.setParameterMatrixSearchSource)
  const language = useAppStore((state) => state.language)
  const t = useCopy(language)
  const pm = (zh: string, en: string) => (language === 'zh-Hant' ? zh : en)
  const dl = (value: string | undefined | null) => displayLabel(value, language)
  const reportReviewError = (code: string, error: unknown) => {
    console.debug('[ParameterMatrix]', code, error)
    setReviewRulesFeedback(operationErrorLabel(code, language))
  }
  const requestedRunId = search.runId || ''
  const runId = requestedRunId
  const hasResolvedRun = Boolean(runId)
  const highlightedBacktestId = search.backtestId || ''

  const [objective, setObjective] = useState('robust_score')
  const objectiveSelection = useRef({runId:'',manual:false})
  const [xAxis, setXAxis] = useState('')
  const [yAxis, setYAxis] = useState('')
  const [aggregation, setAggregation] = useState('median')
  const [reductionMode, setReductionMode] = useState('cluster_median')
  const [viewMode, setViewMode] = useState<'heatmap' | 'contour'>('heatmap')
  const [page, setPage] = useState(1)
  const [pageSize, setPageSize] = useState(10)
  const [fixedParams, setFixedParams] = useState<Record<string, string>>({})
  const [selectedHeatmapCell, setSelectedHeatmapCell] = useState<SelectedHeatmapCell | null>(null)
  const [selectedCellBacktestId, setSelectedCellBacktestId] = useState('')
  const [detailCandidateId, setDetailCandidateId] = useState('')
  const detailPanelRef = useRef<HTMLDivElement>(null)
  const detailTriggerRef = useRef<HTMLElement|null>(null)
  const openCandidateDetail = (candidateId:string)=>{detailTriggerRef.current=document.activeElement instanceof HTMLElement?document.activeElement:null;setDetailCandidateId(candidateId)}
  const closeCandidateDetail = ()=>{setDetailCandidateId('');detailTriggerRef.current?.focus()}
  useEffect(()=>{
    if(!detailCandidateId)return
    const frame=requestAnimationFrame(()=>{detailPanelRef.current?.scrollIntoView({block:'start'});detailPanelRef.current?.focus({preventScroll:true})})
    return ()=>cancelAnimationFrame(frame)
  },[detailCandidateId])
  const [detailStream, setDetailStream] = useState<'audit' | 'timeline'>('audit')
  const [detailPage, setDetailPage] = useState(1)
  const [reviewRulesFeedback, setReviewRulesFeedback] = useState('')
  const [previewPayload, setPreviewPayload] = useState<HeatmapPayload | null>(null)
  const [templateName, setTemplateName] = useState('')
  const [selectedTemplateName, setSelectedTemplateName] = useState('')
  const [filtersOpen, setFiltersOpen] = useState(false)
  const [gateDraft, setGateDraft] = useState<AcceptanceConfig>({})
  const [rankingDraft, setRankingDraft] = useState<RankingConfig>({})

  useEffect(() => {
    if (memberEmbed) return
    if (!window.matchMedia('(min-width: 1201px)').matches) return
    const root = document.documentElement
    if (root.hasAttribute('data-overview-font-ready')) return
    const face = '700 1em "Shippori Mincho"'
    if (document.fonts.check(face, 'lo2cin4bt')) {
      root.setAttribute('data-overview-font-ready', '')
      return
    }
    let loadFrame = 0
    const paintFrame = requestAnimationFrame(() => {
      loadFrame = requestAnimationFrame(() => {
        void document.fonts.load(face, 'lo2cin4bt').then(() => {
          root.setAttribute('data-overview-font-ready', '')
        }).catch(() => { /* Retain the system UI fallback. */ })
      })
    })
    return () => {
      cancelAnimationFrame(paintFrame)
      cancelAnimationFrame(loadFrame)
    }
  }, [])

  useEffect(() => {
    preloadPlotly()
  }, [])

  useEffect(() => { if (runId && runId !== selectedMetricsRunId) setSelectedMetricsRunId(runId) }, [runId, selectedMetricsRunId, setSelectedMetricsRunId])

  const query = useQuery({ queryKey: ['parameter-heatmap', runId, 'basic'], queryFn: ({ signal }) => api.parameterMatrix(runId, 'basic', signal), enabled: hasResolvedRun, ...MATRIX_RESULTS_QUERY })
  const fullQuery = useQuery({ queryKey: ['parameter-heatmap', runId, 'full'], queryFn: ({ signal }) => api.parameterMatrix(runId, 'full', signal), enabled: Boolean(hasResolvedRun && query.data?.run_id === runId), ...MATRIX_RESULTS_QUERY })
  const detailQuery = useQuery({
    queryKey: ['parameter-matrix-candidate-detail', runId, detailCandidateId],
    queryFn: ({ signal }) => api.parameterMatrixCandidateDetail(runId, detailCandidateId, signal),
    enabled: Boolean(hasResolvedRun && detailCandidateId),
    ...MATRIX_QUERY_OPTS,
  })
  const detailView = useMemo(()=>matrixCandidateDetail(detailQuery.data,runId,detailCandidateId),[detailQuery.data,runId,detailCandidateId])
  const legacyDetailPayload = detailView.kind==='legacy'?detailView.payload as CandidateDetailPayload:undefined
  const detailStreamRows = detailView.kind==='legacy'?(detailStream==='audit'?detailView.audit:detailView.timeline):null
  const detailRowsForStream = detailStreamRows ?? []
  const detailPageSize = 50
  const detailTotalPages = Math.max(1, Math.ceil(detailRowsForStream.length / detailPageSize))
  const visibleDetailRows = detailRowsForStream.slice((detailPage - 1) * detailPageSize, detailPage * detailPageSize)
  const basicPayload = query.data?.run_id === runId ? query.data as HeatmapPayload : undefined
  const fullPayload = fullQuery.data?.run_id === runId ? fullQuery.data as HeatmapPayload : undefined
  const basicIds = basicPayload?.rows.map(row => row.backtest_id) || []
  const fullIds = fullPayload?.rows.map(row => row.backtest_id) || []
  const identitiesMatch = !fullPayload || (new Set(basicIds).size === basicIds.length && new Set(fullIds).size === fullIds.length && basicIds.length === fullIds.length && fullIds.every(id => basicIds.includes(id)) && (!basicPayload?.projection_readiness || Boolean(basicPayload.projection_authority && fullPayload.projection_authority && basicPayload.projection_authority.summary === fullPayload.projection_authority.summary && basicPayload.projection_authority.canonical === fullPayload.projection_authority.canonical)))
  const serverPayload = identitiesMatch ? (fullPayload || basicPayload) : undefined
  const enrichmentPending = Boolean(serverPayload?.projection_readiness)
  const payload = previewPayload && previewPayload.run_id === runId ? previewPayload : serverPayload
  const portfolioIntervals = payload?.rows.some(row => row.trade_outcome_basis === 'portfolio_value_intervals') ?? false
  const tradeQualityLabel = portfolioIntervals
    ? pm('組合區段勝率／獲利因子', 'Portfolio interval win rate / profit factor')
    : pm('勝率／獲利因子', 'Win rate / profit factor')
  const axisLabel = (value: string | undefined | null) => mosaic ? `${pm('參數','Parameter')} ${Math.max(0,(payload?.param_axes || []).indexOf(value || '') + 1) || ''}` : parameterAxisLabel(value, language)
  const isTableOnlyParameterReview = requiresParameterTable(payload)
  const varyingAxes = payload ? executedVaryingAxes(payload) : []
  const stripAxis = payload?.param_axes?.length === 1 ? payload.param_axes[0] : varyingAxes.length === 1 ? varyingAxes[0] : undefined
  const templatesQuery = useQuery({
    queryKey: ['parameter-review-templates'],
    queryFn: api.listParameterReviewTemplates,
    staleTime: 10000,
  })
  const previewSeqRef = useRef(0)
  const previewMutation = useMutation({
    mutationFn: async (overrides?: { acceptance?: AcceptanceConfig; ranking?: RankingConfig }) => {
      const seq = ++previewSeqRef.current
      try {
        const result = await api.parameterMatrixReviewPreview(runId, {
          acceptance: overrides?.acceptance || gateDraft,
          ranking: overrides?.ranking || rankingDraft,
        })
        return { seq, result }
      } catch (error) {
        throw { seq, error }
      }
    },
    onSuccess: ({ seq, result }) => {
      if (seq !== previewSeqRef.current) return
      setPreviewPayload(result as HeatmapPayload)
      setShowAllResults(false)
      setPage(1)
      setSelectedHeatmapCell(null)
      setSelectedCellBacktestId('')
      setDetailCandidateId('')
      setReviewRulesFeedback(pm('已把進階檢視規則套用到目前參數研究預覽。', 'Advanced review rules were applied to the current parameter research preview.'))
    },
    onError: (thrown: unknown) => {
      const wrapped = thrown as { seq?: number; error?: unknown }
      if (typeof wrapped?.seq === 'number' && wrapped.seq !== previewSeqRef.current) return
      reportReviewError('parameter_review_preview_failed', wrapped?.error ?? thrown)
    },
  })
  const saveTemplateMutation = useMutation({
    mutationFn: () =>
      api.saveParameterReviewTemplate({
        name: templateName.trim(),
        acceptance: gateDraft,
        ranking: rankingDraft,
      }),
    onSuccess: () => {
      templatesQuery.refetch()
      setSelectedTemplateName(templateName.trim())
      setReviewRulesFeedback(pm(`已儲存檢視範本「${templateName.trim()}」。`, `Saved review template "${templateName.trim()}".`))
    },
    onError: (error: Error) => reportReviewError('parameter_template_save_failed', error),
  })
  const deleteTemplateMutation = useMutation({
    mutationFn: (name: string) => api.deleteParameterReviewTemplate(name),
    onSuccess: (_result, name) => {
      templatesQuery.refetch()
      setSelectedTemplateName('')
      setTemplateName('')
      setReviewRulesFeedback(pm(`已刪除檢視範本「${name}」。`, `Deleted review template "${name}".`))
    },
    onError: (error: Error) => reportReviewError('parameter_template_delete_failed', error),
  })
  const setDefaultTemplateMutation = useMutation({
    mutationFn: (name: string) => api.setDefaultParameterReviewTemplate(name),
    onSuccess: (_result, name) => {
      templatesQuery.refetch()
      query.refetch()
      fullQuery.refetch()
      setReviewRulesFeedback(pm(`已將「${name}」設為新參數研究的預設檢視範本。`, `Set "${name}" as the default parameter research review template.`))
    },
    onError: (error: Error) => reportReviewError('parameter_template_default_failed', error),
  })

  useEffect(() => {
    setDetailPage(1)
    setDetailStream('audit')
  }, [detailCandidateId])

  useEffect(() => {
    setDetailPage((current) => Math.min(current, detailTotalPages))
  }, [detailTotalPages])

  useEffect(() => {
    if (!serverPayload) return
    const sameRun = objectiveSelection.current.runId === runId
    if (!sameRun) objectiveSelection.current = {runId,manual:false}
    if (!objectiveSelection.current.manual) {
      setObjective(current => chooseMatrixObjective(serverPayload, sameRun ? current : serverPayload.study_summary?.objective || 'robust_score'))
    }
  }, [serverPayload, runId])

  const initializedRun = useRef('')
  const xAxisRef = useRef(xAxis)
  xAxisRef.current = xAxis
  useEffect(() => {
    previewSeqRef.current += 1
    setDetailCandidateId('')
    setShowAllResults(false)
    setComparisonFilter('all')
    setReviewRulesFeedback('')
  }, [runId])
  useEffect(() => {
    if (!serverPayload) return
    const firstForRun = initializedRun.current !== runId
    if (firstForRun) {
      initializedRun.current = runId
      setPreviewPayload(null)
      setSelectedHeatmapCell(null)
      setSelectedCellBacktestId('')
    }
    const nextXAxis = serverPayload.param_axes.includes(xAxisRef.current)
      ? xAxisRef.current
      : (serverPayload.default_x_axis || serverPayload.param_axes[0] || '')
    setXAxis(nextXAxis)
    setYAxis((current) => {
      const candidate = serverPayload.param_axes.includes(current) ? current : (serverPayload.default_y_axis || serverPayload.param_axes[1] || serverPayload.param_axes[0] || '')
      if (candidate && candidate !== nextXAxis) return candidate
      return serverPayload.param_axes.find((axis) => axis !== nextXAxis) || candidate
    })
    setAggregation(current => serverPayload.aggregation_modes.includes(current) ? current : (serverPayload.aggregation_modes[0] || ''))
    setReductionMode(current => serverPayload.reduction_modes.includes(current) ? current : (serverPayload.reduction_modes[0] || ''))
    const allowedSources = serverPayload.search_source_options.map(option => option.id).filter(id=>id!=='accepted_candidates')
    const nextSearchSource = allowedSources.includes(searchSource) ? searchSource
      : allowedSources.includes(serverPayload.default_search_source) ? serverPayload.default_search_source : (allowedSources[0] || '')
    if (nextSearchSource !== searchSource) setSearchSource(nextSearchSource)
    setFixedParams((current) => Object.fromEntries(Object.entries(current).filter(([key]) => serverPayload.param_axes.includes(key))))
    if (firstForRun) {
      setGateDraft(serverPayload.pre_review_acceptance_config || {})
      setRankingDraft(serverPayload.ranking_config || {})
      setPage(1)
    }
  }, [serverPayload, searchSource, setSearchSource, runId])

  useEffect(() => {
    if (!payload || !xAxis || !yAxis || xAxis !== yAxis) return
    const fallbackYAxis = payload.param_axes.find((axis) => axis !== xAxis) || yAxis
    if (fallbackYAxis !== yAxis) setYAxis(fallbackYAxis)
  }, [payload, xAxis, yAxis])

  const savedShortlistRows = payload?.shortlist_rows || []
  const singleExecutedResult = payload?.rows.length === 1
  const collapseSingleRoles = singleExecutedResult && savedShortlistRows.length > 1
    && savedShortlistRows.every(row => row.backtest_id === payload?.rows[0].backtest_id)
  const shortlistRows = useMemo(() => collapseSingleRoles ? savedShortlistRows.slice(0, 1) : savedShortlistRows, [collapseSingleRoles, savedShortlistRows])
  const derivedFromExistingResults = isExistingResultsReview(payload)
  const singleSavedCandidateReview = derivedFromExistingResults && singleExecutedResult && shortlistRows.length === 1
    && shortlistRows[0].backtest_id === payload?.rows[0].backtest_id
  const isPortfolioMatrix = payload?.result_type === 'portfolio' || payload?.artifact_type === 'multi_asset_portfolio_backtest'
  const summaryCopy = derivedFromExistingResults
    ? pm('比較已完成的保存參數結果，選擇要進一步檢查的參數組合。', "Compare saved parameter results and choose candidates to review further.")
    : pm('檢查模型建議的參數，選擇要做前向分析的設定。', 'Review model-suggested parameters and choose settings for Walk-Forward Analysis (WFA).')
  const modeLabel = derivedFromExistingResults
    ? pm('回測後排名', 'Post-Run Ranking')
    : dl(payload?.study_summary?.mode || 'single_objective')
  const searchMethodLabel = derivedFromExistingResults
    ? pm('本頁未做即時搜尋', 'No live search on this page')
    : dl(payload?.study_summary?.sampler || 'tpe')
  const searchMethodHelp = derivedFromExistingResults
    ? pm(
      '本頁檢視已保存結果，不執行即時 optimizer；搜尋與評分方法以原始來源紀錄為準。',
      'This page reviews saved results without running a live optimizer; original source records describe any search or scoring method.',
    )
    : pm(
      '用來選擇潛力區域的搜尋方式；TPE 代表搜尋會偏向已經看起來優於平均的區域。',
      'The method used to search promising regions; TPE-style search favours regions that already look stronger than average.',
    )
  const activeAcceptanceConfig = payload?.pre_review_acceptance_config
  const activeRankingConfig = payload?.ranking_config
  const sourceExplanation = derivedFromExistingResults
    ? pm('此摘要與研究指標涵蓋全部已保存結果；表格及熱圖依已套用條件顯示，不是即時自適應搜尋。', 'This summary and research metrics cover all saved results; the table and heatmap reflect applied conditions, not a live adaptive search.')
    : ''
  const warningText = (payload?.study_summary?.warnings || [])
    .filter(item => item !== 'study_summary_derived_from_existing_results')
    .map(item => dl(item)).join(' | ')
  const freeParamCount = payload?.param_axes?.length || 0
  const searchBasisLabel = derivedFromExistingResults ? pm('保存結果', 'Saved results') : pm('即時自適應搜尋', 'Live Adaptive Search')
  const searchBasisHelp = derivedFromExistingResults
    ? pm(
      '本頁比較已保存的參數組合；不代表執行了額外搜尋或獨立驗證。',
      'This page compares saved parameter combinations; it does not imply additional search or independent validation.',
    )
    : pm(
      '顯示參數組合是否由即時 Optuna / 自適應搜尋產生，而不是由已完成的參數測試結果回推。',
      'Shows whether candidates are being generated by live Optuna/adaptive search rather than derived from completed parameter-test results.',
    )
  const searchSourceFilteredShortlist = useMemo(() => shortlistRows.filter((row) => { if (searchSource === 'optuna_suggested_candidates') return ['optuna', 'cluster', 'heatmap plateau'].includes(String(row.source || '').toLowerCase()); return true }), [searchSource, shortlistRows])
  const shortlistViewRows = searchSourceFilteredShortlist
  const hasAppliedGate = (['min_profit_factor','min_win_rate','min_trade_count','max_drawdown_floor'] as const).some(key=>comparisonNumber(activeAcceptanceConfig?.[key])!==null)
  const resultPending = enrichmentPending && ((hasAppliedGate && !showAllResults) || !serverPayload?.objectives.includes(objective))
  const sourceBacktestIds = useMemo(() => {
    const gate = hasAppliedGate && !showAllResults
    const representative = searchSource === 'optuna_suggested_candidates' ? new Set(searchSourceFilteredShortlist.map(row=>row.backtest_id)) : null
    if (!gate && !representative) return null
    return new Set((payload?.rows || []).filter(row=>(!gate || (row as HeatmapRow & {pre_review_status?:string}).pre_review_status==='pre_review_pass') && (!representative || representative.has(row.backtest_id))).map(row=>row.backtest_id))
  }, [hasAppliedGate,showAllResults,searchSource,searchSourceFilteredShortlist,payload])
  useEffect(()=>{setPage(1)},[sourceBacktestIds])
  const effectiveFixedParams = useMemo(() => {
    if (!payload) return {}
    const remainingAxes = (payload.param_axes || []).filter((axis) => axis !== xAxis && axis !== yAxis)
    if (reductionMode === 'fixed') return fixedParams
    const pool = reductionMode === 'top_n_median'
      ? (payload.rows || []).filter((row) => !sourceBacktestIds || sourceBacktestIds.has(row.backtest_id)).slice(0, Math.min(40, Math.max(shortlistViewRows.length, 10)))
      : shortlistViewRows.filter((row) => {
          const normalized = String(row.representative_type || '').toLowerCase()
          if (reductionMode === 'cluster_median') return normalized === 'cluster median'
          return false
        })
    const fallbackPool = (shortlistViewRows.length ? shortlistViewRows : payload.rows || []).filter(row=>!sourceBacktestIds || sourceBacktestIds.has(row.backtest_id))
    const rowsForReduction = pool.length ? pool : fallbackPool
    return Object.fromEntries(remainingAxes.map((axis) => {
      const derived = medianValue(rowsForReduction.map((row: any) => row.params?.[axis]))
      return [axis, derived === null || derived === undefined ? '' : String(derived)]
    }))
  }, [fixedParams, payload, reductionMode, shortlistViewRows, sourceBacktestIds, xAxis, yAxis])
  const filteredRows = useMemo(() => (payload?.rows || []).filter((row) => {
    if (sourceBacktestIds && !sourceBacktestIds.has(row.backtest_id)) return false
    return Object.entries(effectiveFixedParams).every(([key, value]) => !value || key === xAxis || key === yAxis || String(row.params?.[key] ?? '') === value)
  }), [effectiveFixedParams, payload, sourceBacktestIds, xAxis, yAxis])
  const stripCells = useMemo(() => {
    if (!stripAxis) return []
    const groups = new Map<string, HeatmapRow[]>()
    for (const row of filteredRows) {
      const value = row.params?.[stripAxis]
      if (value == null || String(value).trim() === '') continue
      const key = String(value)
      const group = groups.get(key) ?? []
      group.push(row)
      groups.set(key, group)
    }
    const score = (row: HeatmapRow) => asNumber(row[objective as keyof HeatmapRow])
    return [...groups].sort(([a], [b]) => a.localeCompare(b, undefined, { numeric: true })).map(([key, rows]) => {
      const sorted = rows.map(row => ({ row, value: score(row) }))
        .sort((a, b) => (b.value ?? -Infinity) - (a.value ?? -Infinity) || a.row.backtest_id.localeCompare(b.row.backtest_id))
      const values = sorted.flatMap(item => item.value === null ? [] : [item.value])
      return { key, value: aggregate(values, aggregation), candidateId: sorted[0].row.backtest_id,
        selected: rows.some(row => row.backtest_id === detailCandidateId) }
    })
  }, [aggregation, detailCandidateId, filteredRows, objective, stripAxis])
  const stripValues = stripCells.flatMap(cell => cell.value === null ? [] : [cell.value])
  const stripMin = stripValues.reduce((min, value) => Math.min(min, value), Infinity)
  const stripMax = stripValues.reduce((max, value) => Math.max(max, value), -Infinity)
  const heatmapMatrix = useMemo(() => {
    if (!payload || !xAxis || !yAxis) return null
    const xValues = payload.axis_values?.[xAxis] || []
    const yValues = payload.axis_values?.[yAxis] || []
    const z = yValues.map((yValue) => xValues.map((xValue) => {
      const values = filteredRows.filter((row) => row.params?.[xAxis] === xValue && row.params?.[yAxis] === yValue).map((row) => asNumber(row[objective as keyof HeatmapRow])).filter((value): value is number => value !== null)
      return aggregate(values, aggregation)
    }))
    const counts = yValues.map((yValue) => xValues.map((xValue) => filteredRows.filter((row) => row.params?.[xAxis] === xValue && row.params?.[yAxis] === yValue).length))
    const plateau = yValues.map((yValue) => xValues.map((xValue) => {
      const values = filteredRows.filter((row) => row.params?.[xAxis] === xValue && row.params?.[yAxis] === yValue).map((row) => asNumber(row.local_plateau_score)).filter((value): value is number => value !== null)
      return aggregate(values, 'mean')
    }))
    return { xValues, yValues, z, counts, plateau }
  }, [aggregation, filteredRows, objective, payload, xAxis, yAxis])
  const hasPlottableHeatmapValues = Boolean(heatmapMatrix?.z.some((row) => row.some((value) => typeof value === 'number' && Number.isFinite(value))))
  const selectedCellRows = useMemo(() => {
    if (!selectedHeatmapCell) return [] as HeatmapRow[]
    return filteredRows.filter((row) => String(row.params?.[xAxis] ?? '') === selectedHeatmapCell.x && String(row.params?.[yAxis] ?? '') === selectedHeatmapCell.y)
  }, [filteredRows, selectedHeatmapCell, xAxis, yAxis])
  useEffect(() => {
    if (!selectedCellRows.length) {
      setSelectedCellBacktestId('')
      return
    }
    if (selectedCellBacktestId && selectedCellRows.some((row) => row.backtest_id === selectedCellBacktestId)) return
    const bestRow = [...selectedCellRows].sort((left, right) => {
      const rightValue = asNumber(right[objective as keyof HeatmapRow]) ?? -Infinity
      const leftValue = asNumber(left[objective as keyof HeatmapRow]) ?? -Infinity
      return rightValue - leftValue
    })[0]
    setSelectedCellBacktestId(bestRow?.backtest_id || '')
  }, [objective, selectedCellBacktestId, selectedCellRows])
  const selectedCellRow = useMemo(
    () => selectedCellRows.find((row) => row.backtest_id === selectedCellBacktestId) || selectedCellRows[0] || null,
    [selectedCellBacktestId, selectedCellRows],
  )
  const showHeatmapSidebar = (payload?.param_axes || []).some((axis) => axis !== xAxis && axis !== yAxis) || Boolean(selectedCellRow || detailCandidateId)
  const comparisonCandidates = useMemo(()=>mergeMatrixCandidates(payload?.rows || [],payload?.shortlist_rows || []),[payload])
  const selectedCandidateIds = new Set((payload?.shortlist_rows || []).map(row=>row.backtest_id))
  const meaningfulShortlist = selectedCandidateIds.size>0 && comparisonCandidates.some(row=>!selectedCandidateIds.has(row.backtest_id))
  const comparisonPool = comparisonCandidates.filter(row=>(comparisonFilter!=='selected' || !meaningfulShortlist || selectedCandidateIds.has(row.backtest_id)) && (!sourceBacktestIds || sourceBacktestIds.has(row.backtest_id)))
  const comparisonSorted = sortMatrixCandidates(comparisonPool,objective,comparisonDirection)
  const comparisonScale = matrixComparisonScale(comparisonPool.map(row=>row[objective]))
  const totalPages = Math.max(1,Math.ceil(comparisonSorted.length/pageSize))
  const comparisonPageRows = comparisonSorted.slice((page-1)*pageSize,page*pageSize)
  useEffect(()=>{setComparisonDirection('desc');setPage(1)},[objective,runId])
  useEffect(()=>{setPage(1)},[comparisonFilter])
  useEffect(()=>{if(page>totalPages)setPage(totalPages)},[page,totalPages])
  const evidenceImportanceRows = (payload?.parameter_importance || []).filter(item=>item.unique_values>1 && comparisonNumber(item.importance)!==null)
  const importanceScale = matrixComparisonScale(evidenceImportanceRows.map(item=>item.importance))
  const evidenceClusterRows = (payload?.cluster_summary || []).filter(cluster=>cluster.size>0 && comparisonNumber(cluster.metric_basis==='in_sample'?cluster.mean_sharpe:cluster.mean_oos_sharpe)!==null)
  const evidencePlateauRows = (payload?.plateau_summary?.top_cells || []).filter(cell=>comparisonNumber(cell.plateau_score)!==null)
  const researchKeys = ['robust_score','local_plateau_score','stability_score','mean_oos_sharpe','oos_is_ratio']
  const hasSavedResearch = comparisonCandidates.some(row=>researchKeys.some(key=>comparisonNumber(row[key])!==null) || row.roles.some(role=>researchKeys.some(key=>comparisonNumber(role[key])!==null)))
  const hasResearchCapability = enrichmentPending || hasSavedResearch || evidenceImportanceRows.length>0 || evidenceClusterRows.length>0 || evidencePlateauRows.length>0 || Object.keys(payload?.ranking_config || {}).length>0 || Object.keys(payload?.pre_review_acceptance_config || {}).length>0
  const tradeGateLabels = {
    min_profit_factor: portfolioIntervals ? pm('最低區段獲利因子', 'Minimum interval profit factor') : pm('最低獲利因子', 'Minimum profit factor'),
    min_win_rate: portfolioIntervals ? pm('最低區段勝率', 'Minimum interval win rate') : pm('最低勝率', 'Minimum win rate'),
    min_trade_count: portfolioIntervals ? pm('最低組合區段數', 'Minimum portfolio intervals') : pm('最低交易數', 'Minimum trades'),
  }
  const enabledGateChips = (['min_profit_factor','min_win_rate','min_trade_count','max_drawdown_floor'] as const).filter(key=>comparisonNumber(activeAcceptanceConfig?.[key])!==null).map(key=>formatGateChip(({...tradeGateLabels,max_drawdown_floor:pm('最大回撤下限','Drawdown floor')})[key],activeAcceptanceConfig?.[key],language))
  const hasPlateauEvidence = filteredRows.some(row=>comparisonNumber(row.local_plateau_score)!==null)
  const objectiveHoverValue = PERCENT_OBJECTIVES.has(objective) ? '%{z:.1%}' : '%{z:.3f}'
  const comparisonDetailCandidate = comparisonCandidates.find(row=>row.backtest_id===detailCandidateId)
  const selectedCandidateRoles = comparisonCandidates.find(row=>row.backtest_id===selectedCellRow?.backtest_id)?.roles || []
  const roleEvidence = (roles:Record<string,unknown>[])=>roles.map((role,index)=><div className="matrix-role-evidence" key={index}><span>{role.representative_type?displayRepresentativeType(String(role.representative_type),language):pm('保存研究角色','Saved research role')}</span>{researchKeys.filter(key=>comparisonNumber(role[key])!==null).map(key=><span key={key}>{dl(key)} {formatMetric(role[key])}</span>)}</div>)
  const templatesPayload = (templatesQuery.data as ParameterReviewTemplatePayload | undefined)
  const templateItems = (templatesPayload?.templates || []) as ParameterReviewTemplate[]
  const defaultTemplateName = String(templatesPayload?.default_template_name || '')
  const selectedTemplate = templateItems.find((item) => item.name === selectedTemplateName)
  const applySelectedTemplate = () => {
    if (!selectedTemplate) return
    const nextAcceptance = selectedTemplate.acceptance || {}
    const nextRanking = selectedTemplate.ranking || {}
    setGateDraft(nextAcceptance)
    setRankingDraft(nextRanking)
    setTemplateName(selectedTemplate.name)
    previewMutation.mutate({ acceptance: nextAcceptance, ranking: nextRanking })
  }
  const resetAdvancedRules = () => {
    setPreviewPayload(null)
    setGateDraft(serverPayload?.pre_review_acceptance_config || {})
    setRankingDraft(serverPayload?.ranking_config || {})
    setTemplateName('')
    setSelectedTemplateName('')
    setReviewRulesFeedback(pm('已將進階檢視規則重設為本次回測的預設值。', 'Advanced review rules were reset to this run\'s defaults.'))
  }

  const detailMetrics = (row: Record<string, unknown>) => <dl className="craft-values">
    {[...new Set([objective, 'total_return', 'cagr', 'max_drawdown'])].map(key => <div key={key}>
      <dt>{dl(key)}</dt>
      <dd className={metricTone(key,row[key])} title={row[key] == null ? undefined : String(row[key])}>{PERCENT_OBJECTIVES.has(key) ? formatPercentMetric(row[key]) : formatMetric(row[key])}</dd>
    </div>)}
  </dl>

  const candidateDetailPanel = (<div className="research-side-panel" key={detailCandidateId}>
              <div className="research-side-title">{pm("所選組合明細", "Selected candidate details")} <button className="inline-action-button" onClick={closeCandidateDetail}>{pm('關閉','Close')}</button></div>
              <button className="inline-action-button craft-backtest-link" onClick={() => navigate({to:'/metrics/backtests',search:{runId,backtestId:detailCandidateId}})}>{pm('查看單一候選回測 →','View candidate backtest →')}</button>
              {comparisonDetailCandidate && <>{detailMetrics(comparisonDetailCandidate)}<p className="research-side-copy">{pm('參數','Parameters')}: {mosaic ? pm('已遮罩','Hidden') : formatParams((comparisonDetailCandidate.params || comparisonDetailCandidate.semantic_combo || {}) as Record<string,unknown>)}</p>{(!memberEmbed || comparisonDetailCandidate.roles.length > 0) && <div className="matrix-saved-roles">{comparisonDetailCandidate.roles.length ? roleEvidence(comparisonDetailCandidate.roles) : pm('未提供保存角色','No saved roles provided')}</div>}{!memberEmbed && <details className="matrix-candidate-source"><summary>{pm('參數、角色與原始紀錄','Parameters, roles and original records')}</summary><pre className="research-detail-json">{mosaic ? pm('已遮罩','Hidden') : JSON.stringify(comparisonDetailCandidate,null,2)}</pre></details>}</>}

              {!detailCandidateId ? (
                <div className="research-side-copy">{pm("從組合清單選擇明細；參數矩陣會保留在畫面上。", "Select Details in the comparison list; the parameter matrix stays visible.")}</div>
              ) : detailQuery.isLoading ? (
                <div className="inline-loading research-side-copy">{mosaic ? pm('正在載入核對紀錄…','Loading verification records…') : pm(`正在載入 ${detailCandidateId} 的完整核對紀錄…`, `Loading complete verification records for ${detailCandidateId}…`)}</div>
              ) : detailQuery.error ? (
                <div className="research-side-copy">
                  <div>{pm("逐根 K 線詳情暫時不可用；參數矩陣未受影響。", 'Candidate detail is unavailable; the parameter matrix is unchanged.')}</div>
                  <button className="inline-action-button shortlist-action-button" onClick={() => detailQuery.refetch()}>{pm('重試', 'Retry')}</button>
                </div>
              ) : detailView.kind === 'summary' ? (
                <div><p>{pm('此參數組合已保存驗證後摘要；完整明細可沿當時資料重播。', 'This result has a verified summary; complete details can be replayed from the original inputs.')}</p>
                  <p>{pm('核對紀錄','Audit records')}: {pm('僅有摘要；未提供逐項明細','Summary only; rows unavailable')}</p>
                  <p>{pm('時間紀錄','Timeline records')}: {pm('僅有摘要；未提供逐項明細','Summary only; rows unavailable')}</p>
                  <SelectedReplayButton key={`${runId}:${detailCandidateId}`} runId={runId} candidateId={detailCandidateId} language={language}
                    onComplete={() => { void detailQuery.refetch(); void query.refetch() }} />
                </div>
              ) : detailView.kind==='cash' ? (
                <div data-candidate-detail-id={detailView.candidateId}>
                  <p className="research-side-copy mosaic-private-text" data-private-strategy>{detailView.candidateId}</p>
                  <p>{pm('本頁紀錄；完整明細見同一組合的回測。','Loaded page records; full details are available in this candidate’s backtest.')}</p>
                  {detailView.sections.map(section=><section key={section.id} className="matrix-cash-detail">
                    <h4>{section.id==='cash_financial_events'?pm('交易／資金紀錄','Trade / cash records'):pm('資產快照','Asset snapshots')}</h4>
                    {section.rows===null?<p role="status">{pm('此明細未提供','Detail unavailable')}: {section.reason}</p>:<>
                      <p>{pm('本次載入紀錄','Loaded records')}: {section.rows.length}{section.total!==null?<> · {section.id==='cash_financial_events'?pm('保存事件','Saved events'):pm('來源總筆數','Source total')}: {section.total}</>:null}{section.hasMore===true?<> · {pm('仍有後續頁，完整紀錄見回測','More pages exist; view the backtest for complete records')}</>:null}</p>
                      <div className="research-detail-rows">{section.rows.map((item,index)=><details key={index} className="research-detail-row"><summary>{({orders:pm('訂單','Orders'),fills:pm('成交','Fills'),marks:pm('資金紀錄','Cash records'),valuation:pm('資產快照','Asset snapshot')} as Record<string,string>)[item.stream]} · #{index+1}</summary><pre className="research-detail-json">{detailRowJson(item)}</pre></details>)}</div>
                    </>}
                    <details><summary>{pm('來源與分頁','Source and pagination')}</summary><pre className="research-detail-json">{JSON.stringify(section.metadata,null,2)}</pre></details>
                  </section>)}
                  <button className="inline-action-button" onClick={()=>navigate({to:'/metrics/backtests',search:{runId,backtestId:detailView.candidateId}})}>{pm('完整回測明細','Full backtest details')}</button>
                </div>
              ) : detailView.kind==='unavailable' ? <p role="status">{pm('無法顯示此明細合約，請查看同一組合的回測。','This detail contract cannot be displayed; open the same candidate’s backtest.')} <span>{detailView.reason}</span></p>
              : legacyDetailPayload ? (
                <>
                  <div className="research-side-copy" data-candidate-detail-id={legacyDetailPayload.candidate_id}>{legacyDetailPayload.candidate_id} | {pm("保存資料已核對", "Saved data verified")}</div>
                  <div className="candidate-strip-values">
                    <span>{pm('核對紀錄', 'Audit rows')}: {detailView.kind==='legacy'?(detailView.audit?.length ?? '—'):'—'}</span>
                    <span>{pm('時間紀錄', 'Timeline rows')}: {detailView.kind==='legacy'?(detailView.timeline?.length ?? '—'):'—'}</span>
                  </div>
                  <div className="candidate-actions candidate-actions-sidebar">
                    <a className="inline-action-button shortlist-action-button" href={api.parameterMatrixCandidateDetailRawUrl(runId, legacyDetailPayload.candidate_id)} download={`${legacyDetailPayload.candidate_id}.candidate-detail.json`} data-candidate-detail-download={legacyDetailPayload.candidate_id}>
                      {pm("下載完整保存資料", "Download original data")}
                    </a>
                  </div>
                  <div className="research-detail-controls">
                    <div className="candidate-actions">
                      <button className="inline-action-button shortlist-action-button" aria-pressed={detailStream === 'audit'} onClick={() => { setDetailStream('audit'); setDetailPage(1) }}>{pm('逐根 K 線核對', 'Bar-by-bar verification')}</button>
                      <button className="inline-action-button shortlist-action-button" aria-pressed={detailStream === 'timeline'} onClick={() => { setDetailStream('timeline'); setDetailPage(1) }}>{pm('時間紀錄', 'Timeline')}</button>
                    </div>
                    <div className="research-side-copy">{detailStream === 'audit' ? pm("本頁顯示 50 筆核對紀錄；完整資料仍可下載。", "This page shows 50 verification records; complete data can be downloaded.") : pm("本頁顯示 50 筆時間紀錄；完整資料仍可下載。", "This page shows 50 timeline records; complete data can be downloaded.")}</div>
                  </div>
                  {detailStreamRows===null && <p role="status">{pm('此類明細未提供','This detail section is unavailable')}</p>}
                  {detailStreamRows!==null && <div className="research-detail-page-label">{pm('頁面', 'Page')} {detailPage} / {detailTotalPages} · {pm('目前顯示', 'Showing')} {visibleDetailRows.length} / {detailRowsForStream.length}</div>}
                  <div className="research-detail-rows" data-detail-stream={detailStream} data-detail-page={detailPage}>
                    {visibleDetailRows.map((item, index) => (
                      <details key={`${item.stream}-${(detailPage - 1) * detailPageSize + index}`} className="research-detail-row">
                        <summary>{item.stream} · #{(detailPage - 1) * detailPageSize + index + 1}</summary>
                        <pre className="research-detail-json">{detailRowJson(item)}</pre>
                      </details>
                    ))}
                  </div>
                  <div className="pagination-row research-detail-pagination">
                    <button className="ghost-button" disabled={detailPage <= 1} onClick={() => setDetailPage(1)}>{pm('第一頁', 'First')}</button>
                    <button className="ghost-button" disabled={detailPage <= 1} onClick={() => setDetailPage((current) => Math.max(1, current - 1))}>{t('common.previous')}</button>
                    <button className="ghost-button" disabled={detailPage >= detailTotalPages} onClick={() => setDetailPage((current) => Math.min(detailTotalPages, current + 1))}>{t('common.next')}</button>
                    <button className="ghost-button" disabled={detailPage >= detailTotalPages} onClick={() => setDetailPage(detailTotalPages)}>{pm('最後一頁', 'Last')}</button>
                  </div>
                </>
              ) : null}
            </div>)

  if (hasResolvedRun && query.isLoading) return <div className="page-loading" role="status">{t('common.loading.parameterMatrix')}</div>
  if (!runId) return <MissingState message={t('parameterMatrix.selectMetricsFirst')} />
  if (query.error || fullQuery.error || !identitiesMatch) return <div className="page-stack"><MissingState message={t('parameterMatrix.noMatrix')} /><button className="inline-action-button shortlist-action-button" onClick={() => { query.refetch(); fullQuery.refetch() }}>{pm('重試', 'Retry')}</button></div>
  if (!payload) return <div className="page-error">{pm('無法載入參數研究資料。', 'Unable to load parameter research data.')}</div>
  if (payload.availability === 'no_parameter_domain') {
    return <div className="page-stack" data-screenshot-section="parameter_matrix"><p>{payload.source_row_count === 1 ? pm('本次只跑一套設定，沒有參數比較。','This run used one configuration; there is no parameter comparison.') : formatNoParameterReason(payload.reason, language)}</p><button className="inline-action-button" onClick={() => navigate({to:'/metrics/backtests',search:{runId}})}>{pm('查看回測','View backtest')}</button></div>
  }
  if ((payload.param_axes || []).length < 2 && !isTableOnlyParameterReview) return <div data-screenshot-section="parameter_matrix"><MissingState message={t('parameterMatrix.notEnoughParams')} /></div>

  const cellMetric = <label className="research-control-card"><div className="research-control-label">{pm('格內顯示', 'Cell metric')}</div><select className="text-input" value={objective} onChange={(event) => {objectiveSelection.current={runId,manual:true};setObjective(event.target.value)}}>{enrichmentPending && !(payload.objectives || []).includes(objective) && <option value={objective}>{dl(objective)}</option>}{(payload.objectives || []).map((item) => <option key={item} value={item}>{dl(item)}</option>)}</select></label>

  const filterDrawer = hasResearchCapability && <section id="matrix-thresholds" className="matrix-filter-strip metrics-thresholds" hidden={!filtersOpen} {...(!filtersOpen && {inert:''})} aria-label={pm('篩選參數組合','Filter candidates')}>
        <div className="kpi-panel-title">{pm('篩選參數組合','Filter candidates')} <InfoHint label={pm('篩選參數組合','Filter candidates')} body={pm('依條件標示及選入已保存的參數組合，不改變策略買賣；缺資料不算達標。','Marks and selects saved parameter candidates; does not change trading rules. Missing data does not pass.')} /></div>
        <fieldset disabled={enrichmentPending}><legend>{pm('篩選參數組合','Filter candidates')}</legend><div className="matrix-rule-fields"><label className="advanced-rule-field">
              <span>{tradeGateLabels.min_profit_factor}</span>
              <input
                className="text-input"
                type="number"
                step="0.1"
                value={gateDraft.min_profit_factor ?? ''}
                onChange={(event) => setGateDraft((current) => ({ ...current, min_profit_factor: asNullableNumber(event.target.value) }))}
              />
            </label><label className="advanced-rule-field">
              <span>{tradeGateLabels.min_win_rate} (%)</span>
              <input
                className="text-input"
                type="number"
                step="1"
                value={formatPercentInput(gateDraft.min_win_rate)}
                onChange={(event) => setGateDraft((current) => ({ ...current, min_win_rate: parsePercentToRatio(event.target.value) }))}
              />
            </label><label className="advanced-rule-field">
              <span>{tradeGateLabels.min_trade_count}</span>
              <input
                className="text-input"
                type="number"
                step="1"
                value={gateDraft.min_trade_count ?? ''}
                onChange={(event) => setGateDraft((current) => ({ ...current, min_trade_count: asNullableNumber(event.target.value) }))}
              />
            </label><label className="advanced-rule-field">
              <span>{pm('最大可接受回撤（%）', 'Maximum accepted drawdown (%)')} <InfoHint label={pm('最大可接受回撤','Maximum accepted drawdown')} body={pm('輸入20代表最大跌幅不超過20%；缺少資料不算達標。','Enter 20 to accept a maximum loss of 20%; missing data does not pass.')} /></span>
              <input
                className="text-input"
                type="number"
                step="1"
                value={formatDrawdownPercentInput(gateDraft.max_drawdown_floor)}
                onChange={(event) => setGateDraft((current) => ({ ...current, max_drawdown_floor: parseDrawdownPercentToFloor(event.target.value) }))}
              />
            </label></div></fieldset>
<div className="matrix-filter-actions">              <button className="ghost-button shortlist-toolbar-button" onClick={() => previewMutation.mutate(undefined)} disabled={previewMutation.isPending || enrichmentPending}>
                {previewMutation.isPending ? pm('套用中...', 'Applying...') : pm('套用', 'Apply')}
              </button>{hasAppliedGate && <button className="ghost-button shortlist-toolbar-button" onClick={()=>setShowAllResults(value=>!value)}>{showAllResults ? pm('顯示符合條件','Show matching') : pm('顯示全部','Show all')}</button>}</div>
        {enabledGateChips.length>0 && <div className="matrix-enabled-rules">{enabledGateChips.map(chip=><span key={chip}>{chip}</span>)}</div>}

      </section>

  const matrixHeaderActions = <div className="inline-actions matrix-heading">
    {derivedFromExistingResults && <span className="mini-badge">{dl('study_summary_derived_from_existing_results')}</span>}
    <span className="matrix-inline-counts">{pm(`${payload.rows.length}組結果 · ${freeParamCount}個參數`,`${payload.rows.length} results · ${freeParamCount} parameters`)}</span>
    {hasResearchCapability && <>
      <button type="button" className="ghost-button" aria-expanded={filtersOpen} aria-controls="matrix-thresholds" onClick={() => setFiltersOpen(open => !open)}>
        {pm('篩選條件','Filters')}{enabledGateChips.length > 0 && <span className="metrics-filter-count"> ({enabledGateChips.length})</span>}
      </button>
      {hasAppliedGate && <button type="button" className="ghost-button" disabled={previewMutation.isPending || enrichmentPending} onClick={() => {
        const acceptance = {...gateDraft, min_profit_factor:null, min_win_rate:null, min_trade_count:null, max_drawdown_floor:null}
        setGateDraft(acceptance)
        previewMutation.mutate({acceptance})
      }}>{pm('清除篩選','Clear filters')}</button>}
    </>}
    <InfoHint label={pm('結果範圍','Result scope')} body={parameterExecutionSummary(payload,language)+' '+sourceExplanation+' '+summaryCopy} />
  </div>
  return (
    <div className={`page-stack matrix-results-page${derivedFromExistingResults ? ' matrix-completed' : ''}`}>
      {!!warningText && <div className="research-warning-banner" role="status" style={{padding:'8px 12px'}}>{warningText}</div>}

      {reviewRulesFeedback && <p className="research-advanced-feedback" role="status">{reviewRulesFeedback}</p>}
      {stripAxis ? <SectionCard captureId="parameter_matrix" title={pm('單參數熱力矩陣','Single-parameter heatmap')} actions={matrixHeaderActions}>
        {filterDrawer}
        <div className="matrix-primary-controls">{cellMetric}</div>
        {resultPending ? <div className="page-loading" role="status">{t('common.loading.parameterMatrix')}</div> : stripCells.length > 0 ?
          <div className="matrix-axis-strip" role="group" aria-label={axisLabel(stripAxis)} data-testid="matrix-axis-strip">
            {stripCells.map(({ key, value, candidateId, selected }, index) => {
              const best = value !== null && value === stripMax
              const band = value === null ? 'missing' : stripMin === stripMax ? '4' : String(Math.round(4 * (value - stripMin) / (stripMax - stripMin)))
              return <button type="button" key={key} className="matrix-axis-cell" data-band={band} data-best={best}
                aria-pressed={selected} onClick={() => openCandidateDetail(candidateId)}
                title={dl(objective) + (best ? pm(' · 最高值',' · Highest value') : '')}>
                <span>{mosaic ? `${pm('組合','Candidate')} ${index + 1}` : key}</span>
                <strong>{PERCENT_OBJECTIVES.has(objective) ? formatPercentMetric(value) : formatMetric(value)}</strong>
              </button>
            })}
          </div> : <p className="helper-text" role="status">{pm('目前沒有可顯示的參數組合。','No parameter combinations to show.')}</p>}
      </SectionCard> : !isTableOnlyParameterReview && (
      <SectionCard captureId="parameter_matrix" title={pm('參數矩陣','Parameter matrix')} actions={matrixHeaderActions}>
        {filterDrawer}
        <div className="research-heatmap-layout" style={showHeatmapSidebar ? undefined : { gridTemplateColumns: 'minmax(0, 1fr)' }}>
          <div className="research-heatmap-main">
            <div className="matrix-primary-controls">
              {cellMetric}
              <label className="research-control-card"><div className="research-control-label">X {pm('軸', 'Axis')}</div><select className="text-input" value={xAxis} onChange={(event) => setXAxis(event.target.value)}>{(payload.param_axes || []).map((axis) => <option key={axis} value={axis}>{axisLabel(axis)}</option>)}</select></label>
              <label className="research-control-card"><div className="research-control-label">Y {pm('軸', 'Axis')}</div><select className="text-input" value={yAxis} onChange={(event) => setYAxis(event.target.value)}>{(payload.param_axes || []).map((axis) => <option key={axis} value={axis}>{axisLabel(axis)}</option>)}</select></label>
              <details className="matrix-methods matrix-chart-settings" data-testid="matrix-chart-settings"><summary>{pm('圖表設定','Chart settings')}</summary><div className="research-control-grid">
              {(payload.param_axes || []).some(axis=>axis!==xAxis && axis!==yAxis) && <label className="research-control-card"><div className="research-control-label">{pm('其餘參數', 'Other parameters')}</div><select className="text-input" value={reductionMode} onChange={(event) => setReductionMode(event.target.value)}>{(payload.reduction_modes || []).map((mode) => <option key={mode} value={mode}>{dl(mode)}</option>)}</select></label>}
              <label className="research-control-card"><div className="research-control-label">{pm('聚合方式', 'Aggregation')}</div><select className="text-input" value={aggregation} onChange={(event) => setAggregation(event.target.value)}>{(payload.aggregation_modes || []).map((mode) => <option key={mode} value={mode}>{dl(mode)}</option>)}</select></label>
              <label className="research-control-card"><div className="research-control-label">{pm('顯示方式', 'View Mode')}</div><select className="text-input" value={viewMode} onChange={(event) => setViewMode(event.target.value as 'heatmap' | 'contour')}><option value="heatmap">{pm('熱圖', 'Heatmap')}</option><option value="contour">{pm('等高線', 'Contour')}</option></select></label>
              {(payload.search_source_options || []).filter(option=>option.id!=='accepted_candidates').length>1 && <label className="research-control-card research-control-card-wide"><div className="research-control-label">{pm('搜尋來源', 'Search Source')}</div><select className="text-input" value={searchSource} onChange={(event) => setSearchSource(event.target.value)}>{(payload.search_source_options || []).filter(option=>option.id!=='accepted_candidates').map((option) => <option key={option.id} value={option.id}>{dl(option.id || option.label)}</option>)}</select><div className="research-control-helper">{searchSourceCopy(searchSource, language)}</div></label>}
            </div></details>
            </div>

            {resultPending ? <div className="page-loading" role="status">{t('common.loading.parameterMatrix')}</div> : hasPlottableHeatmapValues ? (
            <Plot
              data={[
                viewMode === 'contour'
                  ? { type: 'contour', x: heatmapMatrix?.xValues, y: heatmapMatrix?.yValues, z: heatmapMatrix?.z, customdata: heatmapMatrix?.plateau?.map((row, rowIndex) => row.map((plateauScore, colIndex) => [heatmapMatrix?.counts?.[rowIndex]?.[colIndex] ?? null, plateauScore])), colorscale: 'Viridis', contours: { coloring: 'heatmap' }, hovertemplate: `${mosaic ? "" : `${axisLabel(xAxis)}=%{x}<br>${axisLabel(yAxis)}=%{y}<br>`}${dl(objective)}=${objectiveHoverValue}<br>${pm('樣本數', 'Samples')}=%{customdata[0]}${hasPlateauEvidence ? `<br>${pm('穩定區分數', 'Plateau Score')}=%{customdata[1]:.3f}` : ''}<extra></extra>` }
                  : { type: 'heatmap', x: heatmapMatrix?.xValues, y: heatmapMatrix?.yValues, z: heatmapMatrix?.z, customdata: heatmapMatrix?.plateau?.map((row, rowIndex) => row.map((plateauScore, colIndex) => [heatmapMatrix?.counts?.[rowIndex]?.[colIndex] ?? null, plateauScore])), colorscale: 'Viridis', hovertemplate: `${mosaic ? "" : `${axisLabel(xAxis)}=%{x}<br>${axisLabel(yAxis)}=%{y}<br>`}${dl(objective)}=${objectiveHoverValue}<br>${pm('樣本數', 'Samples')}=%{customdata[0]}${hasPlateauEvidence ? `<br>${pm('穩定區分數', 'Plateau Score')}=%{customdata[1]:.3f}` : ''}<extra></extra>` },
              ]}
              layout={makeChartLayout({
                xTitle: axisLabel(xAxis),
                yTitle: axisLabel(yAxis),
                xaxis: { tickmode: 'array', tickvals: heatmapMatrix?.xValues, ticktext: heatmapMatrix?.xValues.map(String), showticklabels: !mosaic },
                yaxis: { tickmode: 'array', tickvals: heatmapMatrix?.yValues, ticktext: heatmapMatrix?.yValues.map(String), showticklabels: !mosaic },
                margin: { l: 72, r: 28, t: 30, b: 68 },
              })}
              config={plotConfig}
              className="plot-card"
              useResizeHandler
              style={{ width: '100%', height: '360px' }}
              onClick={(event: any) => {
                const point = event?.points?.[0]
                if (!point) return
                setSelectedHeatmapCell({ x: String(point.x), y: String(point.y) })
              }}
            />
            ) : (
              <p className="helper-text" role="status">{pm(`目前「${dl(objective)}」在所選範圍沒有可繪製的有效數值。請切換指標或篩選條件；已完成參數組合保留於本頁參數組合清單。`, `No plottable values for ${dl(objective)} in the current selection. Choose another objective or filter; completed candidates remain in the candidate list on this page.`)}</p>
            )}
          </div>

          {showHeatmapSidebar ? <aside className="research-heatmap-sidebar">
            {(payload.param_axes || []).some(axis=>axis!==xAxis && axis!==yAxis) && <div className="research-side-panel"><div className="research-side-title">{pm('其餘參數','Other parameters')} <InfoHint label={pm('固定參數','Fixed parameters')} body={describeReductionMode(reductionMode,language)} /></div><div className="research-filter-stack">
              {(payload.param_axes || []).filter(axis=>axis!==xAxis && axis!==yAxis).map(axis=><label key={axis} className="research-filter-label"><span>{axisLabel(axis)}</span><select className="text-input" value={reductionMode==='fixed'?(fixedParams[axis] || ''):(effectiveFixedParams[axis] || '')} onChange={event=>{setFixedParams(current=>({...current,[axis]:event.target.value}));setPage(1)}} disabled={reductionMode!=='fixed'}><option value="">{pm('全部數值','All values')}</option>{(payload.axis_values?.[axis] || []).map(value=><option key={String(value)} value={String(value)}>{mosaic ? pm('已遮罩','Hidden') : String(value)}</option>)}</select></label>)}
            </div></div>}
            {selectedCellRow ? <div className="research-side-panel matrix-selected" key={selectedCellRow.backtest_id}><div className="research-side-title">{pm('所選組合明細','Selected candidate details')}</div>
              <p className="matrix-selected-params mosaic-private-text" data-private-strategy>{formatParams(selectedCellRow.params)}</p>
              {selectedCellRows.length>1 && <select className="text-input" value={selectedCellBacktestId} onChange={event=>setSelectedCellBacktestId(event.target.value)}>{selectedCellRows.map((row,index)=><option key={row.backtest_id} value={row.backtest_id}>{mosaic ? `${pm("組合","Candidate")} ${index+1}` : row.label}</option>)}</select>}
              {detailMetrics(selectedCellRow as unknown as Record<string, unknown>)}
              {roleEvidence(selectedCandidateRoles)}
              <div className="candidate-actions"><button className="inline-action-button" onClick={()=>openCandidateDetail(selectedCellRow.backtest_id)}>{pm('明細','Details')}</button><button className="inline-action-button" onClick={()=>navigate({to:'/metrics/backtests',search:{runId,backtestId:selectedCellRow.backtest_id}})}>{pm('查看單一候選回測 →','View candidate backtest →')}</button></div>
            </div> : hasPlottableHeatmapValues ? <p className="helper-text">{pm('點選格子查看結果','Select a cell to view its result')}</p> : null}
          </aside> : null}
        </div>
        {!resultPending && hasPlottableHeatmapValues && !showHeatmapSidebar && <p className="helper-text">{pm('點選格子查看結果','Select a cell to view its result')}</p>}
      </SectionCard>
      )}

      {resultPending ? <div className="page-loading" role="status">{t('common.loading.parameterMatrix')}</div> : <SectionCard title={pm('組合比較','Candidate comparison')} actions={<div className="inline-actions">{isTableOnlyParameterReview && !stripAxis ? matrixHeaderActions : null}{meaningfulShortlist && <div className="candidate-actions"><button className="inline-action-button" aria-pressed={comparisonFilter==='all'} onClick={()=>setComparisonFilter('all')}>{pm('全部','All')}</button><button className="inline-action-button" aria-pressed={comparisonFilter==='selected'} onClick={()=>setComparisonFilter('selected')}>{pm('已選','Selected')}</button></div>}<select aria-label={pm('每頁列數','Rows per page')} className="text-input text-input-compact" value={pageSize} onChange={event=>{setPageSize(Number(event.target.value));setPage(1)}}>{[10,20,50].map(size=><option key={size} value={size}>{pm(`每頁${size}列`,`${size} per page`)}</option>)}</select></div>}>
        {isTableOnlyParameterReview && !stripAxis && filterDrawer}
        <p className="mobile-table-hint">{t('common.scrollTable')}</p>
        <div className="matrix-comparison-scroll" role="region" aria-label={pm('組合比較','Candidate comparison')} tabIndex={0}><table className="data-table matrix-comparison-table craft-table" data-testid="matrix-comparison"><thead><tr>
          <th>{pm('參數','Parameters')}</th><th aria-sort={comparisonDirection==='desc'?'descending':'ascending'}><button className="matrix-sort-button" onClick={()=>setComparisonDirection(current=>current==='desc'?'asc':'desc')}>{dl(objective)} <span className="table-sort-indicator" key={comparisonDirection} aria-hidden="true">{comparisonDirection === 'asc' ? '▲' : '▼'}</span></button> <InfoHint label={pm('比較尺度','Comparison scale')} body={pm('全清單共用零基準與尺度；負值向左，缺值不畫條。排序不改保存排名。','All displayed candidates share one zero baseline and scale. Negative values extend left; missing values have no bar. Sorting does not change saved rank.')} /></th>
          <th>{dl('total_return')}</th><th>{dl('max_drawdown')}</th><th>{tradeQualityLabel}</th>{portfolioIntervals && <th>{pm('調倉次數','Rebalance count')}</th>}<th className="table-center">{pm('操作','Actions')}</th>
        </tr></thead><tbody>{comparisonPageRows.map(row=>{
          const value=comparisonNumber(row[objective]),bar=comparisonScale.bar(value),params=(row.params || row.semantic_combo || {}) as Record<string,unknown>
          return <tr key={row.backtest_id} className={row.backtest_id===selectedCellRow?.backtest_id || row.backtest_id===detailCandidateId?'matrix-comparison-selected':''}>
            <td><span className="mosaic-private-text" data-private-strategy title={mosaic ? undefined : row.backtest_id}>{Object.keys(params).length ? Object.entries(params).map(([key,value]) => <span className="matrix-param" key={key}><small>{key}</small> {String(value)}</span>) : '—'}</span><div className="matrix-role-tags">{Array.from(new Set(row.roles.map(role=>role.representative_type).filter((kind):kind is string=>typeof kind==='string' && !!kind))).map(kind=><span key={kind}>{displayRepresentativeType(kind,language)}</span>)}</div></td>
            <td><div className="matrix-comparison-value"><strong className={`craft-key ${metricTone(objective,value)}`}>{PERCENT_OBJECTIVES.has(objective)?formatPercentMetric(value):formatMetric(value)}</strong>{bar && <span className="matrix-comparison-track" aria-hidden="true"><i className="matrix-comparison-zero" style={{left:comparisonScale.zero+'%'}}/><i className={`matrix-comparison-fill ${metricTone(objective,value)}`} style={{left:bar.left+'%',width:bar.width+'%'}}/></span>}</div></td>
            <td className={`craft-key ${metricTone('total_return',row.total_return)}`}>{formatPercentMetric(row.total_return)}</td>
            <td className={`craft-key ${metricTone('max_drawdown',row.max_drawdown)}`} title={row.max_drawdown == null ? undefined : String(row.max_drawdown)}>{formatPercentMetric(row.max_drawdown)}</td>
            <td>{enrichmentPending ? t('common.loading.parameterMatrix') : <ExecutedMatrixTradeSummary runId={runId} row={row as unknown as HeatmapRow} resultType={String(row.result_type || payload.result_type || '')} zh={language==='zh-Hant'} />}</td>
            {portfolioIntervals && <td className="craft-dim">{formatMetric(row.rebalance_count)}</td>}
            <td className="table-center"><div className="candidate-actions"><button className="inline-action-button" onClick={()=>openCandidateDetail(row.backtest_id)}>{pm('明細','Details')}</button><button className="inline-action-button" onClick={()=>navigate({to:'/metrics/backtests',search:{runId,backtestId:row.backtest_id}})}>{pm('回測','Backtest')}</button></div></td>
          </tr>
        })}</tbody></table></div>
        {comparisonSorted.length===0 && <p className="helper-text" role="status">{pm('沒有符合目前條件的組合。','No candidates match the current conditions.')}</p>}
        {totalPages>1 && <div className="pagination-row"><button className="ghost-button" disabled={page<=1} onClick={()=>setPage(current=>current-1)}>{t('common.previous')}</button><span>{page} / {totalPages}</span><button className="ghost-button" disabled={page>=totalPages} onClick={()=>setPage(current=>current+1)}>{t('common.next')}</button></div>}
      </SectionCard>}
      {detailCandidateId && <div className="matrix-detail-section" key={detailCandidateId} ref={detailPanelRef} tabIndex={-1}>{candidateDetailPanel}<SelectedAccountBenchmark runId={runId} candidateId={detailCandidateId} strategy={comparisonDetailCandidate} language={language}/></div>}



      {(evidenceImportanceRows.length>0 || evidenceClusterRows.length>0 || evidencePlateauRows.length>0) && <SectionCard title={pm('參數分析','Parameter analysis')}>
        <div className="matrix-analysis-grid">
        {evidenceImportanceRows.length>0 && <div className="matrix-importance"><h4>{pm('參數重要度','Parameter importance')} <InfoHint label={pm('參數重要度','Parameter importance')} body={pm('比較改變各參數時，這批結果的綜合分數差異。數值越高代表差異越大，並非未來表現預測。','Compares how composite scores differ when each parameter changes in this set of results. Higher values mean greater differences, not a prediction of future performance.')} /></h4>{evidenceImportanceRows.map(item=>{const bar=importanceScale.bar(item.importance)!;return <div key={item.parameter} className="matrix-importance-row"><span>{axisLabel(item.parameter)}</span><span className="matrix-comparison-track" aria-hidden="true"><i className="matrix-comparison-zero" style={{left:importanceScale.zero+'%'}}/><i className="matrix-comparison-fill" style={{left:bar.left+'%',width:bar.width+'%'}}/></span><strong>{formatMetric(item.importance,2)}</strong></div>})}</div>}
        {evidenceClusterRows.length>0 && <div className="matrix-comparison-scroll matrix-clusters"><table className="data-table"><thead><tr><th>{pm('群組','Cluster')}</th><th>{pm('參數代表','Representative parameters')}</th><th>{pm('組數','Candidates')}</th><th>{pm('平均夏普／依據','Mean Sharpe / basis')}</th></tr></thead><tbody>{evidenceClusterRows.map(cluster=><tr key={cluster.cluster_id}><td>{cluster.cluster_id}</td><td><span className="mosaic-private-text" data-private-strategy>{formatParams(cluster.representative_params)}</span></td><td>{cluster.size}</td><td>{formatMetric(cluster.metric_basis==='in_sample'?cluster.mean_sharpe:cluster.mean_oos_sharpe,2)} <span className="chart-metadata">{cluster.metric_basis==='in_sample'?pm('回測內','In sample'):'OOS'}</span></td></tr>)}</tbody></table></div>}
        {evidencePlateauRows.length>0 && <div className="matrix-comparison-scroll matrix-plateau"><table className="data-table craft-table"><thead><tr><th>X / Y</th><th>{pm('穩定區分數','Plateau score')}</th><th>{pm('樣本數','Samples')}</th></tr></thead><tbody>{evidencePlateauRows.map((cell,index)=><tr key={index}><td><span className="mosaic-private-text" data-private-strategy>{String(cell.x)} / {String(cell.y)}</span></td><td className="craft-key">{formatMetric(cell.plateau_score,2)}</td><td className="craft-dim">{formatInteger(cell.sample_count)}</td></tr>)}</tbody></table></div>}
        </div>
      </SectionCard>}
      {hasResearchCapability ? <details className="matrix-rule-editor"><summary>{pm('比較規則與範本','Comparison rules and templates')} <InfoHint label={pm('方法與含義','Methods and meaning')} body={[sourceExplanation,searchBasisHelp,modeLabel,searchMethodHelp].filter(Boolean).join(' ')} /></summary><details className="matrix-candidate-source"><summary>{pm('原始方法與來源紀錄','Original method and source records')}</summary><pre className="research-detail-json">{mosaic ? pm('已遮罩','Hidden') : JSON.stringify(payload,null,2)}</pre></details>
        <div className="matrix-rule-groups">
        <fieldset><legend>{pm('排序權重','Ranking weights')}</legend><div className="matrix-rule-fields"><label className="advanced-rule-field">
              <span>{pm('排名設定檔', 'Ranking Profile')}</span>
              <select
                className="text-input"
                value={String(rankingDraft.profile || activeRankingConfig?.profile || 'balanced')}
                onChange={(event) => setRankingDraft((current) => ({ ...current, profile: event.target.value }))}
              >
                {['balanced', 'stability_first', 'performance_first', 'drawdown_aware'].map((profile) => (
                  <option key={profile} value={profile}>{dl(profile)}</option>
                ))}
              </select>
            </label><label className="advanced-rule-field">
              <span>{pm('夏普比率權重', 'Sharpe Weight')}</span>
              <input
                className="text-input"
                type="number"
                step="0.05"
                value={rankingDraft.weights?.sharpe_weight ?? ''}
                onChange={(event) => setRankingDraft((current) => ({
                  ...current,
                  weights: { ...(current.weights || {}), sharpe_weight: asNullableNumber(event.target.value) },
                }))}
              />
            </label><label className="advanced-rule-field">
              <span>{pm('穩定區權重', 'Plateau Weight')}</span>
              <input
                className="text-input"
                type="number"
                step="0.05"
                value={rankingDraft.weights?.plateau_weight ?? ''}
                onChange={(event) => setRankingDraft((current) => ({
                  ...current,
                  weights: { ...(current.weights || {}), plateau_weight: asNullableNumber(event.target.value) },
                }))}
              />
            </label><label className="advanced-rule-field">
              <span>{pm('回撤懲罰', 'Drawdown Penalty')}</span>
              <input
                className="text-input"
                type="number"
                step="0.05"
                value={rankingDraft.weights?.drawdown_penalty_weight ?? ''}
                onChange={(event) => setRankingDraft((current) => ({
                  ...current,
                  weights: { ...(current.weights || {}), drawdown_penalty_weight: asNullableNumber(event.target.value) },
                }))}
              />
            </label></div></fieldset></div>
          <div className="advanced-template-row">
            <label className="advanced-rule-field advanced-rule-field-grow">
              <span>{pm('範本名稱', 'Template Name')}</span>
              <input
                className="text-input"
                value={templateName}
                onChange={(event) => setTemplateName(event.target.value)}
                placeholder={pm('例如 stability-first-manual', 'For example: stability-first-manual')}
              />
            </label>
            <label className="advanced-rule-field advanced-rule-field-grow">
              <span>{pm('已儲存範本', 'Saved Templates')}</span>
              <select
                className="text-input"
                value={selectedTemplateName}
                onChange={(event) => setSelectedTemplateName(event.target.value)}
              >
                <option value="">{pm('選擇範本', 'Choose Template')}</option>
                {templateItems.map((template) => (
                  <option key={template.name} value={template.name}>{template.is_default ? `${template.name} | ${pm('預設', 'Default')}` : template.name}</option>
                ))}
              </select>
            </label>
          </div>
          <div className="candidate-review-toolbar candidate-review-toolbar-advanced">
            <div className="candidate-review-toolbar-group candidate-review-toolbar-group-primary">

              <button className="ghost-button shortlist-toolbar-button" onClick={applySelectedTemplate} disabled={!selectedTemplate}>
                {pm('載入範本', 'Load Template')}
              </button>
              <button className="ghost-button shortlist-toolbar-button" onClick={() => saveTemplateMutation.mutate()} disabled={saveTemplateMutation.isPending || !templateName.trim()}>
                {saveTemplateMutation.isPending ? pm('儲存中...', 'Saving...') : pm('儲存範本', 'Save Template')}
              </button>
              <button
                className="ghost-button shortlist-toolbar-button"
                onClick={() => { if (selectedTemplate) setDefaultTemplateMutation.mutate(selectedTemplate.name) }}
                disabled={!selectedTemplate || setDefaultTemplateMutation.isPending}
              >
                {setDefaultTemplateMutation.isPending ? pm('設定中...', 'Setting...') : pm('設為預設', 'Set as Default')}
              </button>
              <button
                className="ghost-button shortlist-toolbar-button"
                onClick={() => { if (selectedTemplate) deleteTemplateMutation.mutate(selectedTemplate.name) }}
                disabled={!selectedTemplate || deleteTemplateMutation.isPending}
              >
                {deleteTemplateMutation.isPending ? pm('刪除中...', 'Deleting...') : pm('刪除範本', 'Delete Template')}
              </button>
            </div>
            <div className="candidate-review-toolbar-group candidate-review-toolbar-group-secondary">
              <button className="ghost-button shortlist-toolbar-button" onClick={resetAdvancedRules}>
                {pm('重設', 'Reset')}
              </button>
            </div>
          </div>
      </details> : <p className="matrix-capability-note">{pm('未提供額外研究數據；保存指標仍可正常比較，不代表回測失敗。','No additional research data was provided. Saved metrics remain comparable; this is not a backtest failure.')}</p>}
    </div>
  )
}
