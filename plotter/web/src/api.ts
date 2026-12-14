import type { StrategyBlock } from './pages/strategyBlocks'
import type { MetricsOverviewPayloadV1 } from './contracts.generated'
import type { Paged, CatalogRun, Candidate, Selection, CompositionJob, CompositionAnalysisJob, CompositionAnalysisSelection, CompositionPublicResult, CompositionCharts, TablePage, CompositionBenchmarkCatalog, CompositionBenchmarkSelection } from './pages/compositionModel'
import { chunkMetricsSeriesIds, mergeMetricsSeriesPayloads } from './metricsSeriesDelivery'

const API_BASE = '/api/app'

export type RunCenterModule = 'autorunner' | 'wfa'

export type CompositionSavedProjection = {
  drawdown: Array<{time_ms:number; drawdown:number}>; equity_count:number;
  source_return_distribution?: { histogram:Array<{lower_fraction:number;upper_fraction:number;count:number}> };
  index_point_distribution?: Array<{lower:number;upper:number;count:number}>;
  positive_concentration?: Array<{trade_share:number;profit_share:number}>;
  acf_unavailable_reason?:string; streak_unavailable_reason?:string;
}

export type MetricsNavigationHeader = {
  projection: 'header'
  analytics_complete: false
  run_id: string
  strategy_summary: Record<string, any>
  time_context: Record<string, any> | null
  annualization: null
  annualization_status: 'unavailable'
  candidates: Array<{ backtest_id: string; parameters: Record<string, unknown> }>
  unavailable_summary_fields: string[]
}

export type CashPerformanceLink = {schema_version:'cash_performance_link.v1';run_id:string;candidate_id:string} & (
  {available:false;status:'unavailable'|'error';reason:string} | {
    available:true;status:'verified';reason:null;result_type:'cash_spot';metric_keys:string[]
    native_result_hash:string;request_hash:string;source_bundle_id:string;source_content_hash:string
    currency:string;money_scale:number;performance_source_hash:string;curve_source_hash:string;curve_row_count:number
  })

export type PerpetualSection = 'perpetual_fills' | 'perpetual_account_history' | 'perpetual_valuation_series' | 'perpetual_orders' | 'perpetual_trade_cycles'
export type PerpetualScales = { money_scale: number; price_scale: number; quantity_scale: number }
export type MarketPriceReferencePoint = {
  row_index: number; observation_time_ns: string; session_label: string; reference_row_index: number | null
  market_index: number | null; strategy_index: number | null; missing_reason: string | null; missing_rows_before: number
}
type MarketPriceReferenceIdentity = {
  schema_version: 'market_price_reference.v1'; run_id: string; candidate_id: string
  tradable: false; base: 100; definitions: Record<string,string>
}
export type MarketPriceReferenceReport = MarketPriceReferenceIdentity & ({
  available: false; reason: string; display_points: []
} | {
  available: true; reason: null; valuation_source_hash: string; reference_source_hash: string
  feature_id: string; provider: string; symbol: string; max_age_ns: string
  valuation_row_count: number; reference_row_count: number; common_count: number; missing_count: number
  missing_reasons: Record<string,number>; first_common_time_ns: string; last_common_time_ns: string
  display_points: MarketPriceReferencePoint[]
})
export type PerpetualBenchmarkReport = {
  schema_version:'perpetual_benchmark_report.v1'; run_id:string; candidate_id:string; market_price_reference_is_tradable:false
} & ({ available:false; reason:string; display_points:[] } | {
  available:true; reason:null; benchmark_candidate_id:string; relation_hash:string; primary_request_hash:string; benchmark_request_hash:string
  primary_result_hash:string; benchmark_result_hash:string; source_bundle_id:string; source_content_hash:string; benchmark_kind:'tradable_buy_and_hold_account'
  benchmark_metrics:Record<'total_return'|'cagr'|'sharpe'|'calmar',NativeMetric>
  excess:{total_return:number|null;cagr:number|null;unit:'fraction_difference';percentage_point_display_multiplier:100;reason:string|null}
  information_ratio:NativeMetric & {active_return_mean:number|null;active_return_sample_std:number|null;return_count:number;frequency:'per_valuation_observation';annualized:false;formula:string}
  valuation_count:number; display_points_omitted_count:number
  display_points:Array<{row_index:number;observation_time_ns:string;session_label:string;primary_equity_atoms:string;benchmark_equity_atoms:string}>
  pair_contract:{currency:string;money_scale:number;window:unknown;valuation_alignment:'complete_one_for_one_no_interpolation';validation:string;sample_basis:string}
})

export type PerpetualEquityPeriod = {period: string; coverage: 'observed'; partial: true; first_session_label: string; last_session_label: string; observation_count: number; baseline_equity_atoms: string; ending_equity_atoms: string; simple_return: number | null; reason: string | null}
export type NativeMetric = { value: number | null; reason: string | null }
export type PerpetualEquityReport = {
  public_value_basis?: 'index_base_100'
  observation_risk?: { signed_return_p01?:number|null; worst_01_mean_return?:number|null; tail_01_sample_count?:number; skewness?:number|null; excess_kurtosis?:number|null; moments_reason?:string|null; distribution_method?:string; moment_definition?:string; available:boolean; reason:string|null; sample_count:number; signed_return_p05:number|null; worst_05_mean_return:number|null; frequency:string; method:string; interval_ns?:string; tail_sample_count?:number; annualized?:false }
  exposure?: { available:boolean; value:number|null; reason:string|null; missing_sources?:string[]; definition?:string; unit?:string; held_duration_ns?:string; scored_duration_ns?:string; start_time_ns?:string; end_time_ns?:string; cycle_count?:number; source_hashes?:string[] }

  schema_version: 'perpetual_equity_report.v1'; run_id: string; candidate_id: string; source_hash: string | null
  scope: 'candidate'; currency: string; money_scale: number; available: boolean; reason: string | null; capability_status: string
  valuation_row_count: number; definitions: Record<string,string>
  statistics: null | {opening_equity_atoms: string; terminal_equity_atoms: string; start_time_ns: string; end_time_ns: string
    total_simple_return: number | null; total_return_reason: string | null; maximum_drawdown: number | null; maximum_drawdown_reason: string | null
    average_drawdown?: number | null; average_drawdown_reason?: string | null
    recovery_factor?: number | null; recovery_factor_reason?: string | null
    recovered_duration_p75_ns?: string | null; recovered_duration_p90_ns?: string | null; recovery_percentile_reason?: string | null
    deepest_drawdown_row_index: number | null; recovery_segment_count: number; recovered_segment_count: number; longest_observed_duration_ns: string}
  months: PerpetualEquityPeriod[]; years: PerpetualEquityPeriod[]
  maximum_drawdown_segment?: null | {peak_row_index: number; first_underwater_row_index: number; trough_row_index: number; recovery_row_index: number | null; peak_time_ns: string; trough_time_ns: string; recovery_time_ns: string | null; observed_until_time_ns: string; duration_ns: string; drawdown: number; status: 'open' | 'recovered'}
  recovery_segments: Array<{peak_row_index: number; first_underwater_row_index: number; recovery_row_index: number | null; peak_time_ns: string; recovery_time_ns: string | null; observed_until_time_ns: string; duration_ns: string; status: 'open' | 'recovered'}>
  recovery_segments_omitted_count: number
  display_points: Array<{row_index: number; observation_time_ns: string; session_label: string; opening_equity_anchor: boolean; equity_atoms: string; running_peak_atoms: string; drawdown: number | null; drawdown_reason: string | null}>
}
export type PerpetualPercentageAnalysis = {available:false;reason:string} | {
  available:true; reason:null; definition:'cycle_net_including_fees_funding_over_opening_notional.v1'
  source_hashes:{cycles:string;fills:string;journal:string}
  cycle_row_count:number;fill_row_count:number;completed_count:number
  mean_winning_fraction:number|null;mean_losing_fraction:number|null
  histogram:Array<{lower_fraction:number;upper_fraction:number;count:number}>
  acf:{available:false;reason:string} | {available:true;reason:null;points:Array<{lag:number;correlation:number}>;reference_band:number}
  audit_samples:Array<{cycle_id:string;exit_time_ns:string;opening_notional_atoms:string;net_realized_atoms:string;net_return_fraction:number}>
}
export type PerpetualTradeReport = {
  streaks?: {available:boolean;reason:string|null;method:string;sample_count:number;population:string;unit:string;definition:string;chronology?:string;source_hash:string;source_hashes?:Record<string,string>|null;max_consecutive_wins:number|null;max_consecutive_losses:number|null}
  cycle_metrics?: { population:string; sample_count:number|null; completed_cycle_win_fraction:NativeMetric & {winning_count:number|null;denominator:number|null}; mean_net_cycle_return_fraction:NativeMetric & {denominator:number|null} }
  percentage_analysis?:PerpetualPercentageAnalysis
  schema_version: 'perpetual_trade_report.v1'; run_id: string; candidate_id: string
  source_hash: string | null; scope: 'candidate'; currency: string; money_scale: number
  available: boolean; reason: string | null; capability_status: string
  statistics: null | {
    completed_count: number; open_count: number; winning_count: number; losing_count: number; breakeven_count: number
    completed_net_realized_atoms: string; positive_net_realized_atoms: string; negative_net_realized_atoms: string
    mean_pnl: null | { atoms_numerator: string; completed_cycle_denominator: number }
    profit_factor: number | null; profit_factor_reason: string | null
  }
  histogram_basis: 'net_realized_currency_amount'; histogram: Array<{lower_atoms: string; upper_atoms: string; count: number}>
  positive_top_20_percent: null | {population: string; positive_cycle_count: number; selected_cycle_count: number; selected_positive_atoms: string; all_positive_atoms: string; fraction: number}
  concentration_reason: string | null
  cycle_row_count?: number | null
  positive_lorenz?: null | {population: 'positive_completed_cycles_ascending_net_realized_atoms'; positive_cycle_count: number; all_positive_atoms: string
    display_points: Array<{positive_cycle_index: number; cycle_fraction: number; profit_fraction: number}>}
  positive_gini?: number | null; positive_lorenz_reason?: string | null
}
export type CashEquityReport = Omit<PerpetualEquityReport,'schema_version'> & {schema_version:'cash_equity_report.v1'}
export type CashPercentageAnalysis = {available:false;reason:string} | Omit<Extract<PerpetualPercentageAnalysis,{available:true}>,'definition'|'source_hashes'|'audit_samples'> & {
  mean_net_fraction:number|null;mean_net_fraction_reason:string|null
  definition:'cash_cycle_native_net_over_opening_gross_consideration.v1';source_hashes:{cycles:string;fills:string;financial:string}
  audit_samples:Array<{instrument:string;cycle_id:string;exit_time_ns:string;opening_notional_atoms:string;net_realized_atoms:string;net_return_fraction:number}>
}
export type AccountPercentageAnalysis = PerpetualPercentageAnalysis | CashPercentageAnalysis
export type CashTradeReport = Omit<PerpetualTradeReport,'schema_version'|'percentage_analysis'> & {schema_version:'cash_trade_report.v1';percentage_analysis?:CashPercentageAnalysis}
export type AccountEquityReport = PerpetualEquityReport | CashEquityReport
export type AccountTradeReport = PerpetualTradeReport | CashTradeReport
export type CashAnalysis = {
  schema_version:'cash_analysis.v1';run_id:string;candidate_id:string;request_hash:string;native_result_hash:string
  source_bundle_id:string;source_content_hash:string;result_type:'cash_ledger_only';performance_claims:false
  equity:CashEquityReport | {schema_version:'cash_equity_report.v1';available:false;reason:string};trade:CashTradeReport | {schema_version:'cash_trade_report.v1';available:false;reason:string};source_hashes:Record<'equity'|'trade',string[]>;artifact_source_refs:Record<'equity'|'trade',string[]>
}
export type PerpetualPriceMarker = {
  fill_id: string; event_time_ns: string; price_atoms: string; side: string
  order_id?: string; cycle_id?: string; open_cycle_id?: string; close_cycle_id?: string
}
export type NativePriceChart<T extends 'perpetual_price' | 'cash_spot_price'> = { schema_version: 'plot_bundle.v1'
  chart_type: T; run_id: string; axes: {x:string;y:string}
  source_hashes: string[]; artifact_source_refs: string[]
  price_chart: { candidate_id: string; instrument: string; price_scale: number; display_mode: string
    source: { bundle_id: string; content_hash: string }
    original_bar_count: number; displayed_bar_count: number; original_fill_count: number; displayed_fill_count: number
    bars: Array<{ start_time_ns: string; end_time_ns: string; open: number; high: number; low: number; close: number; source_row_count: number }>
    markers: PerpetualPriceMarker[] }
} | { available: false; reason: string }
export type PerpetualPriceChart = NativePriceChart<'perpetual_price'>
export type CashPriceChart = NativePriceChart<'cash_spot_price'> & {instruments?:string[]}
export type PerpetualCycleQuery = {
  side?: 'long' | 'short'; completed?: boolean
  entry_from_ns?: string; entry_to_ns?: string; min_net_realized_atoms?: string
  sort_by?: 'native' | 'entry_asc' | 'entry_desc' | 'net_realized_asc' | 'net_realized_desc'
}
export type PerpetualSourceAudit = { available: false; scope: 'run'; reason: string } | {
  available: true; scope: 'run'; run_id: string; candidate_audit_available: false
  lineage_status: 'complete' | 'partial' | 'unknown'; coverage_level: string
  audit: { row_count?: number; missing_ratio?: number; duplicate_timestamp_count?: number; monotonic_time?: boolean; audit_available: boolean }
  coverage_audit_status: 'provided' | 'not_provided'
  input_sources: Array<{ provider?: string | null; symbols?: string[]; calendar_id?: string | null; requested_start?: string | null; requested_end?: string | null }>
  warnings: string[]; seal_receipt: { available: false; reason: 'not_declared_in_lineage' }
}
export type PerpetualDetail = {
  result_type: 'usdt_perpetual'; label: string
  result_materialization?: 'full' | 'summary_only'; detail_available?: boolean
  source_audit?: PerpetualSourceAudit
  summary: { actual_fills: number; closed_trade_statistics_available: boolean
    display_timing?: { requested_start?: string; requested_end?: string; effective_score_start?: string; effective_score_end?: string; history_start?: string; mode?: string; first_ready_timestamp?: string | null; first_order_timestamp?: string | null; first_fill_timestamp?: string | null; first_ready_scope?: string; first_ready_source?:string; first_ready_reason?:string|null; timing_source?:string; timing_scope?:string; computation_start?:string; request_hash?:string }
    trade_summary?: { available?: boolean; completed_count?: number | null; winning_count?: number | null; open_count?: number | null }
    terminal: Record<string, string | boolean | null>; performance: Record<string, unknown> | null }
  execution_spec: { account: { scales: PerpetualScales; identity: { instrument: string; base_currency: string }
    initial_margin_bps: number; maintenance_margin_bps: number; initial_wallet?: string }
    cost: { fee: { notional_bps: number; fixed_fee: string }; slippage: { bps: number } }
    open_eligibility: string; capacity_policy: string; liquidation_policy: string }
}
export type PerpetualPage = {
  available?: true
  section: PerpetualSection; scales: PerpetualScales; currency: string; rows: Record<string, unknown>[]
  pagination: { next_cursor: string | null; has_next: boolean; offset: number; row_count: number; global_row_count?: number; page_size: number }
} | { available: false; reason: string; rows: Record<string, unknown>[] }

export type DecimalString = string & { readonly __decimalString: unique symbol }
export type CashDetailFamily = 'orders' | 'fills' | 'marks'
export type CashDetailAvailability = 'full' | 'summary' | 'legacy'

export type CashFinancialRow = {
  side?: 'Buy' | 'Sell'
  stable_event_id: string
  event_order: number
  fill_id: string | null
  event_kind: string
  effective_time_decimal: DecimalString
  sequence_decimal: DecimalString
  canonical_payload: string
  price_scale?: number | null
  quantity_scale?: number | null
  money_scale?: number | null
  currency?: string | null
  settlement_currency?: string | null
  price_unit?: string | null
  quantity_unit?: string | null
  money_unit?: string | null
  [key: string]: unknown
}

export type CashFamilyAvailability = {
  available: boolean
  reason: string | null
  count: string | null
}

export type CashArtifactLocator = {
  schema: string | null
  relative_path: string | null
  sha256: string | null
  row_count: number | null
  byte_count: number | null
}

export type CashFinancialDetailPayload = {
  schema_version: 'cash_financial_detail.v1'
  contract_id: 'lo2cin4bt.cash_financial_detail.v1'
  run_id: string
  candidate_id: string
  section: 'cash_financial_events'
  detail_availability: CashDetailAvailability
  unavailable_reason: string | null
  family_availability: Record<CashDetailFamily, CashFamilyAvailability>
  retention: {
    mode: CashDetailAvailability
    event_count: string
    order_count: string | null
    fill_count: string | null
    mark_count: string | null
    financial_digest: string | null
    artifact: CashArtifactLocator
  }
  rows: Record<CashDetailFamily, CashFinancialRow[]>
  pagination: {
    cursor: string | null
    next_cursor: string | null
    page_size: number
    has_next: boolean
    stable_order: 'committed_event_order'
  }
}

export type CashFinancialDetailOptions = {
  pageSize?: 50 | 100 | 200
  cursor?: string
  signal?: AbortSignal
}

export type CashValuationRow = {
  stable_mark_event_id: string
  source_row_id: string
  source_identity: string
  event_time_ns: string
  available_time_ns: string
  sequence_decimal: string
  mark_price_atoms: string
  cash_atoms: string
  position_quantity_atoms: string
  position_basis_atoms: string
  entry_fee_pool_atoms: string
  market_value_atoms: string
  unrealized_atoms: string
  nav_atoms: string
  currency: string
  currency_source_identity: string
  price_scale: string
  price_basis: string
  corporate_action_status: string
}

export type CashValuationDetailPayload = {
  schema_version: 'cash_valuation_detail.v1'
  contract_id: 'lo2cin4bt.cash_valuation_detail.v1'
  run_id: string
  candidate_id: string
  section: 'cash_valuation'
  detail_availability: 'full' | 'partial'
  request_id: string
  request_hash: string
  source_bundle_id: string
  source_content_hash: string
  currency: string
  valuation_model_id: string
  status: 'available' | 'unavailable'
  nav_status: 'available' | 'unavailable'
  series_complete: boolean
  expected_mark_count: string
  observed_mark_count: string
  window_start: string
  window_end: string
  final_nav_atoms: string | null
  realized_pnl_atoms?: string | null
  terminal_position_open: boolean
  terminal_liquidation: false
  performance_claims: false
  total_return_status: 'unavailable'
  unavailable_reason: string | null
  artifact: {
    schema_version: 'cash_valuation_series.v1'
    relative_path: string
    sha256: string
    manifest_sha256: string
    row_count: string
  }
  rows: CashValuationRow[]
  pagination: {
    cursor: string | null
    next_cursor: string | null
    page_size: number
    total_count: number
    has_more: boolean
    stable_order: 'committed_series_order'
  }
}

export type CashValuationDetailOptions = {
  pageSize?: 50 | 100 | 200
  cursor?: string
  signal?: AbortSignal
}

export class AppApiError extends Error {
  status: number
  path: string
  code: string
  detail: string

  constructor(path: string, status: number, code: string, detail: string) {
    super('app_api_request_failed')
    this.name = 'AppApiError'
    this.status = status
    this.path = path
    this.code = code
    this.detail = detail
  }
}

async function readApiError(response: Response): Promise<{ code: string; detail: string }> {
  const fallback = `HTTP ${response.status}`
  try {
    const payload = await response.json() as {
      error?: { code?: unknown; message?: unknown }
      detail?: unknown
    }
    return {
      code: typeof payload.error?.code === 'string' ? payload.error.code : 'request_failed',
      detail: typeof payload.error?.message === 'string'
        ? payload.error.message
        : typeof payload.detail === 'string' ? payload.detail : fallback,
    }
  } catch {
    return { code: 'request_failed', detail: fallback }
  }
}

async function getJson<T>(path: string, signal?: AbortSignal): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, { signal })
  if (!response.ok) {
    const error = await readApiError(response)
    throw new AppApiError(path, response.status, error.code, error.detail)
  }
  return response.json() as Promise<T>
}

async function postJson<T>(path: string, payload: unknown): Promise<T> {
  return requestJson<T>(path, 'POST', payload)
}

async function requestJson<T>(path: string, method: string, payload?: unknown, headers?: Record<string, string>, signal?: AbortSignal): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    method,
    signal,
    headers: { 'Content-Type': 'application/json', ...headers },
    body: payload === undefined ? undefined : JSON.stringify(payload),
  })
  if (!response.ok) {
    const error = await readApiError(response)
    throw new AppApiError(path, response.status, error.code, error.detail)
  }
  return response.json() as Promise<T>
}

const enc = encodeURIComponent
const qs = (p: Record<string, string>) => new URLSearchParams(p)
const btPath = (runId: string, id: string, suffix = '') => `/backtests/${enc(runId)}/${enc(id)}${suffix}`
const mPath = (runId: string, suffix: string) => `/metrics/${enc(runId)}${suffix}`
const compPath = (runId: string, suffix = '') => `/compositions/${enc(runId)}${suffix}`
const cPath = (suffix: string) => `/compositions/${suffix}`
const batchPath = (id: string, suffix = '') => `/batches/${enc(id)}${suffix}`
const CFG = '/run-center/strategy-config'
const TPL = '/parameter-review/templates'

export type CopilotModel = { id: string; label: string }
export type CopilotModelsResponse = {
  ok: boolean
  provider_id: string
  source: 'live' | 'unconfigured' | 'unavailable'
  models: CopilotModel[]
  count?: number
  requires_key?: boolean
  message?: string
}

export const api = {
  copilotModels: (payload: { provider_id: string; base_url?: string; api_key?: string }, signal?: AbortSignal) =>
    requestJson<CopilotModelsResponse>('/copilot/models', 'POST', payload, undefined, signal),
  perpetualPriceChart: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<PerpetualPriceChart>(btPath(runId, candidateId, '/perpetual-price-chart'), signal),
  cashPriceChart: (runId: string, candidateId: string, signal?: AbortSignal, symbol?: string) =>
    getJson<CashPriceChart>(btPath(runId, candidateId, `/cash-price-chart${symbol ? '?' + qs({ symbol }) : ''}`), signal),
  cashAnalysis: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<CashAnalysis>(btPath(runId, candidateId, '/cash-analysis'), signal),
  cashAnalysisSummary: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<CashAnalysis>(btPath(runId, candidateId, '/cash-analysis?view=summary'), signal),
  perpetualTradeReport: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<PerpetualTradeReport>(btPath(runId, candidateId, '/perpetual-trade-report'), signal),
  accountBenchmarkReport: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<PerpetualBenchmarkReport>(btPath(runId, candidateId, '/account-benchmark-report'), signal),
  perpetualEquityReport: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<PerpetualEquityReport>(btPath(runId, candidateId, '/perpetual-equity-report'), signal),
  marketPriceReference: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<MarketPriceReferenceReport>(btPath(runId, candidateId, '/market-price-reference'), signal),
  selectedReplay: (runId: string, candidateId: string) =>
    postJson<any>(`/runs/${enc(runId)}/candidates/${enc(candidateId)}/selected-replay`, {}),
  selectedReplayStatus: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<any>(`/runs/${enc(runId)}/candidates/${enc(candidateId)}/selected-replay`, signal),
  perpetualDetailPage: (runId: string, candidateId: string, section: PerpetualSection,
    options: { cursor?: string; pageSize?: number; orderId?: string; cycleId?: string; fillId?: string; timeNs?: string; signal?: AbortSignal } & PerpetualCycleQuery = {}) => {
    const params = qs({ page_size: String(options.pageSize ?? 50) })
    if (options.cursor) params.set('cursor', options.cursor)
    if (options.orderId) params.set('order_id', options.orderId)
    if (options.cycleId) params.set('cycle_id', options.cycleId)
    if (options.timeNs) params.set('time_ns', options.timeNs)
    if (section === 'perpetual_fills' && options.fillId) params.set('fill_id', options.fillId)
    if (section === 'perpetual_trade_cycles') {
      for (const key of ['side', 'completed', 'entry_from_ns', 'entry_to_ns', 'min_net_realized_atoms', 'sort_by'] as const) {
        if (options[key] !== undefined) params.set(key, String(options[key]))
      }
    }
    return getJson<PerpetualPage>(btPath(runId, candidateId, `/sections/${section}?${params}`), options.signal)
  },
  compositionCatalog: (kind: string, q: string, page: number, signal?: AbortSignal, includeHistory = false) =>
    getJson<Paged<CatalogRun>>(cPath(`catalog?${qs({ kind, q, page: String(page), include_history: String(includeHistory) })}`), signal),
  compositionCandidates: (runId: string, q: string, page: number, signal?: AbortSignal) =>
    getJson<Paged<Candidate>>(cPath(`sources/${enc(runId)}/candidates?${qs({ q, page: String(page) })}`), signal),
  compositionSelection: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<Selection>(cPath(`sources/${enc(runId)}/selection?${qs({ candidate_id: candidateId })}`), signal),
  createComposition: (job: CompositionJob, key: string) => requestJson<{ batch_id: string; status: string }>('/compositions', 'POST', job, { 'Idempotency-Key': key }),
  compositionAnalysisSelection: (runId: string, signal?: AbortSignal) =>
    getJson<CompositionAnalysisSelection>(cPath(`analysis/sources/${enc(runId)}/selection`), signal),
  compositionBenchmarkCatalog: (signal?: AbortSignal) =>
    getJson<CompositionBenchmarkCatalog>(cPath('benchmarks/catalog'), signal),
  compositionBenchmarkSavedSelection: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<CompositionBenchmarkSelection>(cPath(`benchmarks/sources/${enc(runId)}/selection?${qs({ candidate_id: candidateId })}`), signal),
  compositionBenchmarkSelection: (benchmarkId: string, signal?: AbortSignal) =>
    getJson<CompositionBenchmarkSelection>(cPath(`benchmarks/${enc(benchmarkId)}/selection`), signal),
  createCompositionAnalysis: (job: CompositionAnalysisJob, key: string) =>
    requestJson<{ batch_id: string; status: string }>(cPath('analysis'), 'POST', job, { 'Idempotency-Key': key }),
  compositionResult: (runId: string, signal?: AbortSignal) => getJson<CompositionPublicResult>(compPath(runId), signal),
  compositionMetricExport: (runId: string, surface: 'export' | 'ai-readable', signal?: AbortSignal) =>
    getJson<Record<string, unknown>>(compPath(runId, `/${surface}`), signal),
  compositionSavedProjection: (runId: string, signal?: AbortSignal) => getJson<CompositionSavedProjection>(compPath(runId, '/saved-projection'), signal),
  compositionCharts: (runId: string, signal?: AbortSignal) => getJson<CompositionCharts>(compPath(runId, '/charts'), signal),
  compositionTable: (runId: string, role: string, page: number, pageSize: number, signal?: AbortSignal) =>
    getJson<TablePage>(compPath(runId, `/tables/${enc(role)}?page=${page}&page_size=${pageSize}`), signal),
  compositionDownload: (runId: string, role: string) => `${API_BASE}${compPath(runId, `/tables/${enc(role)}/download`)}`,
  liveStatus: () => getJson<any>('/live-status'),
  commandCenter: (signal?: AbortSignal) => getJson<any>('/command-center', signal),
  strategyCapabilities: () => getJson<{
    schema_version: 'strategy_capabilities.v1'
    version: string
    registered_operation_count: number
    building_blocks: StrategyBlock[]
    connectors: Record<string, { connector_id: string; scopes: string[] }>
    operations_by_usage_site: Record<string, string[]>
    output_combinations: Array<{ account_models: string[]; workflow_ids: string[]; profile_ids: string[]; materialization: string }>
  }>('/run-center/strategy-capabilities'),
  runCenterConfigs: () => getJson<any>('/run-center/configs'),
  readStrategyConfig: (configPath: string) =>
    getJson<{ config_path: string; content: string; content_sha256: string }>(`${CFG}?${qs({ config_path: configPath })}`),
  preflightStrategyConfig: (payload: { config_path: string; content: string }) =>
    postJson<{ status: string; request_hash: string; content_sha256: string; window: unknown }>(`${CFG}/preflight`, payload),
  saveStrategyConfig: (payload: { config_path: string; content: string; expected_current_sha256: string }) =>
    postJson<{ status: string; content_sha256: string; backup_path: string | null }>(`${CFG}/save`, payload),
  openFolder: (payload: { target: string }) =>
    postJson<any>('/folders/open', payload),
  openWorkspace: (payload: { target: string }) =>
    postJson<any>('/workspace/open', payload),
  createBatch: (payload: { module: RunCenterModule; config_paths: string[] }) =>
    postJson<any>('/batches', payload),
  getBatch: (batchId: string, signal?: AbortSignal) => getJson<any>(batchPath(batchId), signal),
  cancelBatch: (batchId: string) => postJson<any>(batchPath(batchId, '/cancel'), {}),
  metricsRuns: () => getJson<any[]>('/metrics/runs'),
  captureScreenshotBundle: (payload: { run_id: string; backtest_id: string; mosaic: boolean }) =>
    postJson<any>('/screenshots', payload),
  wfaRuns: () => getJson<any[]>('/wfa/runs'),
  metricsOverview: (runId: string, signal?: AbortSignal) =>
    getJson<MetricsOverviewPayloadV1>(mPath(runId, '/overview'), signal),
  metricsHeader: (runId: string, signal?: AbortSignal) =>
    getJson<MetricsNavigationHeader>(mPath(runId, '/overview?projection=header'), signal),
  metricsPortfolioRun: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<any>(mPath(runId, `/portfolio-runs/${enc(candidateId)}`), signal),
  metricsSeries: async (runId: string, candidateIds: string[], signal?: AbortSignal) => {
    const payloads = []
    const batches = chunkMetricsSeriesIds(candidateIds)
    for (let batchIndex = 0; batchIndex < batches.length; batchIndex += 1) {
      const batch = batches[batchIndex]
      payloads.push(await getJson<any>(
        mPath(runId, `/series?candidate_ids=${batch.map(enc).join(',')}&include_benchmark=${batchIndex === 0}`),
        signal,
      ))
    }
    return mergeMetricsSeriesPayloads(payloads)
  },
  parameterMatrix: (runId: string, projection: 'basic' | 'full' = 'full', signal?: AbortSignal) =>
    getJson<any>(mPath(runId, `/parameter-matrix?include_benchmark=false&projection=${enc(projection)}`), signal),
  parameterMatrixCandidateDetail: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<any>(mPath(runId, `/parameter-matrix/candidates/${enc(candidateId)}/detail`), signal),
  parameterMatrixCandidateDetailRawUrl: (runId: string, candidateId: string) =>
    `${API_BASE}${mPath(runId, `/parameter-matrix/candidates/${enc(candidateId)}/detail/raw`)}`,
  parameterMatrixReviewPreview: (
    runId: string,
    payload: {
      acceptance?: Record<string, unknown>
      ranking?: Record<string, unknown>
    },
  ) => postJson<any>(mPath(runId, '/parameter-matrix/review-preview'), payload),
  listParameterReviewTemplates: () =>
    getJson<any>(TPL),
  saveParameterReviewTemplate: (payload: {
    name: string
    acceptance?: Record<string, unknown>
    ranking?: Record<string, unknown>
  }) => postJson<any>(TPL, payload),
  deleteParameterReviewTemplate: (name: string) =>
    requestJson<any>(TPL, 'DELETE', { name }),
  setDefaultParameterReviewTemplate: (name: string) =>
    requestJson<any>(`${TPL}/default`, 'PUT', { name }),
  wfaDashboard: (runId: string, signal?: AbortSignal) => getJson<any>(`/wfa/${enc(runId)}/dashboard`, signal),
  backtestDetail: (runId: string, backtestId: string, signal?: AbortSignal, projection?: 'summary') =>
    getJson<any>(btPath(runId, backtestId, projection ? '?projection=summary' : ''), signal),
  backtestDetailSection: (
    runId: string,
    backtestId: string,
    section: string,
    page = 1,
    pageSize = 50,
    signal?: AbortSignal,
  ) => getJson<any>(
    btPath(runId, backtestId, `/sections/${enc(section)}?page=${page}&page_size=${pageSize}`),
    signal,
  ),
  cashNativeProjection: (runId: string, candidateId: string, family: 'orders' | 'fills' | 'trade_cycles', page = 1, pageSize = 50, signal?: AbortSignal) =>
    getJson<{ available: boolean; reason?: string; rows: Record<string, unknown>[]; pagination?: { offset: number; row_count: number; has_next: boolean } }>(
      btPath(runId, candidateId, `/sections/cash_${family}?page=${page}&page_size=${pageSize}`),
      signal,
    ),
  cashFinancialDetail: (
    runId: string,
    candidateId: string,
    options: CashFinancialDetailOptions = {},
  ) => {
    const params = qs({ page: '1', page_size: String(options.pageSize ?? 50) })
    if (options.cursor) params.set('cursor', options.cursor)
    return getJson<CashFinancialDetailPayload>(
      btPath(runId, candidateId, `/sections/cash_financial_events?${params}`),
      options.signal,
    )
  },
  cashValuationDetail: (
    runId: string,
    candidateId: string,
    options: CashValuationDetailOptions = {},
  ) => {
    const params = qs({ page_size: String(options.pageSize ?? 50) })
    if (options.cursor) params.set('cursor', options.cursor)
    return getJson<CashValuationDetailPayload>(
      btPath(runId, candidateId, `/sections/cash_valuation?${params}`),
      options.signal,
    )
  },
  backtestCsvUrl: (runId: string, backtestId: string) =>
    `${API_BASE}${btPath(runId, backtestId, '/export.csv')}`,
  backtestRawUrl: (runId: string, backtestId: string) =>
    `${API_BASE}${btPath(runId, backtestId, '/export.raw')}`,
}

export const createBatchSocket = (batchId: string): WebSocket =>
  new WebSocket(`${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.host}${API_BASE}${batchPath(batchId, '/stream')}`)
