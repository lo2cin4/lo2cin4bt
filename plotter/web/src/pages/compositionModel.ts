export type SourceIdentity = {
  run_id: string; candidate_id: string; result_hash: string; parameter_hash: string; data_version: string
}
export type CompositionBenchmarkRequest =
  | { kind: 'saved_strategy_nav'; identity: SourceIdentity }
  | { kind: 'passive_total_return_price'; benchmark_id: string; attestation_content_hash: string }
export type CompositionBenchmarkSelection = {
  schema_version: 'composition_benchmark_selection.v1'; benchmark: CompositionBenchmarkRequest;
  label: string; valuation_currency: string; calendar_id: string; provenance_kind?: string;
  availability_policy?: string; coverage_start_ms?: number; coverage_end_ms?: number
}
export type CompositionBenchmarkCatalog = {
  schema_version: 'composition_benchmark_catalog.v1'; items: CompositionBenchmarkSelection[];
  unavailable: { benchmark_id: string; reason: string }[]; unavailable_reason: string | null; limit: number
}
export type CompositionBenchmarkSummary = {
  selection: CompositionBenchmarkRequest; label: string; valuation_currency: string; calendar_id: string;
  provenance_kind?: string; availability_policy?: string; coverage_start_ms?: number; coverage_end_ms?: number;
  comparison?: Record<string, unknown>
}
export type Selection = {
  identity: SourceIdentity; valuation_currency: string; period_seconds: number;
  daily: boolean; calendar_id: string; symbols: string[]
}
export type Allocation = Selection & { label: string; parameterLabel?: string; percent: string }
export type Paged<T> = { rows: T[]; page: number; page_size: number; total_rows: number }
export type CatalogRun = {
  workflow?: 'strategy_composition' | 'strategy_composition_analysis';
  run_id: string; label: string; candidate_count: number; created_at: string;
  series_id: string; series_status: 'verified' | 'isolated'; history_count: number;
  is_latest: boolean; series_rank: number; latest_run_id: string
}
export type Candidate = { candidate_id: string; label: string; parameters: Record<string, unknown>; parameter_status?: 'available' | 'fixed' | 'unavailable' }
export type Metric = { value: number | null; unavailable_reason: string | null }
export type MetricDefinition = { formula_id: string; unit: string; basis: string; definition: string; cost_scope: string; sample_basis: string; sample_count: number; producer: string; source_roles: string[] }
export type Cell = string | number | boolean | null
export type TablePage = Paged<Record<string, Cell>> & { columns: string[]; role: string }
export type CompositionJob = {
  schema_version: 'strategy_composition_job.v1'; name: string;
  config: {
    schema_version: 'strategy_composition.v1'; mode: 'initial_only' | 'periodic';
    rebalance_schedule: string | null; rebalance_fee_bps: number; risk_free_rate_annual: number;
    rolling_window: number; rolling_pairs: number[][]; valuation_mode: 'unconverted_return_index'
  };
  sources: { identity: SourceIdentity; weight_bps: number }[]
}
export type CompositionResult = {
  schema_version?: 'strategy_composition_bundle.v1' | 'strategy_composition_bundle.v2';
  execution_mode?: 'reconfigure_new'; requested_window?: CompositionWindow; effective_window?: CompositionWindow;
  calculation?: CompositionCalculation; boundary_trade_policy?: string;
  analysis_cash_attribution?: Record<string, Metric | number | string | number[]>;
  analysis_trade_statistics?: Record<string, Metric | number | string | number[]>;
  metric_contract_version?: string; metric_definitions?: Record<string, MetricDefinition>;
  run_id: string; name: string; config: CompositionJob['config'];
  weights_bps: number[]; source_currencies: string[];
  sources: { identity: SourceIdentity; label: string }[];
  start_time_ms: number; end_time_ms: number; observation_count: number;
  aligned_period: { kind: string; seconds?: number; months?: number };
  metrics: Record<string, Metric>; trade_statistics?: Record<string, Metric | number | string | number[]>;
  cash_attribution?: Record<string, Metric | number | string | number[]>;
  cumulative_sleeve_pnl: number[]; variance_contributions: Metric[]; total_rebalance_fees: number;
  tables: Record<string, { row_count: number }>
  benchmark?: CompositionBenchmarkSummary
}
export type CompositionAnalysisResult = {
  schema_version: 'strategy_composition_analysis_bundle.v2'; execution_mode: 'analyze_saved';
  run_id: string; name: string; metric_contract_version: string;
  metrics: Record<string, Metric>; metric_definitions: Record<string, MetricDefinition>;
  analysis_cash_attribution: Record<string, Metric | number | string | number[]>;
  analysis_trade_statistics: Record<string, Metric | number | string | number[]>;
  parent: SavedCompositionIdentity; normalization: Record<string, number | string>;
  requested_window: CompositionWindow; effective_window: CompositionWindow;
  calculation: CompositionCalculation; return_interval_count: number; excluded_first_row_rebalance_fee: number;
  boundary_trade_policy: string; interval_boundary: string; initial_allocation_fee_policy: string;
  tables: Record<string, { row_count: number }>; sources: { identity: SourceIdentity; label: string }[];
  correlations: unknown[]; rolling_correlations: unknown[]; monthly_returns: unknown[]; yearly_returns: unknown[];
  variance_contributions: Metric[];
  benchmark?: CompositionBenchmarkSummary
}
export type CompositionPublicResult = CompositionResult | CompositionAnalysisResult
export type CompositionCharts = {
  equity: Record<string, number | null>[]; sleeves: Record<string, number>[];
  benchmark?: Record<string, number | string | boolean | null>[];
  correlations: Record<string, Cell>[]; rolling: Record<string, Cell>[];
  source_observations: number; display_observations: number; sampled: boolean
}

// Decimal text -> integer basis points. Never silently round user allocations.
export function percentBps(value: string): number | null {
  if (!/^\d{1,3}(?:\.\d{1,2})?$/.test(value.trim())) return null
  const [whole, fraction = ''] = value.trim().split('.')
  const bps = Number(whole) * 100 + Number(fraction.padEnd(2, '0'))
  return bps <= 10000 ? bps : null
}
export function allocationTotal(rows: Allocation[]): number | null {
  const weights = rows.map(row => percentBps(row.percent))
  return weights.some(value => value === null) ? null : weights.reduce<number>((sum, n) => sum + n!, 0)
}
export const sourceKey = (identity: Pick<SourceIdentity, 'run_id' | 'candidate_id'>) => `${identity.run_id}/${identity.candidate_id}`
export const sourceSearch = (identity: SourceIdentity) => ({ runId: identity.run_id, backtestId: identity.candidate_id })

// Presentation only: never infer parameter meaning from the candidate slug.
export function candidateParameterLabel(candidate: Candidate, zh = true): string {
  const names: Record<string, string> = { month_week: '月內週次', weekday: '星期' }
  const days: Record<string, string> = { monday: '一', tuesday: '二', wednesday: '三', thursday: '四', friday: '五', saturday: '六', sunday: '日' }
  const fields = Object.entries(candidate.parameters).sort(([a], [b]) => a.localeCompare(b))
  if (!fields.length) return (candidate.parameter_status === 'fixed' || (!candidate.parameter_status && candidate.candidate_id.endsWith(':fixed')))
    ? (zh ? '固定配置（無參數矩陣）' : 'Fixed configuration (no parameter matrix)') : (zh ? '參數詳情未提供' : 'Parameter details unavailable')
  return fields.map(([key, value]) => {
    const label = zh ? names[key] || key : key
    const shown = zh && key === 'weekday' && typeof value === 'string' && days[value] ? days[value] : String(value)
    return `${label} = ${shown}`
  }).join(' · ')
}

// Split 10,000 integer basis points; any remainder goes to the first rows.
export function equalAllocationPercents(count: number): string[] {
  if (!Number.isInteger(count) || count < 1 || count > 32) return []
  const base = Math.floor(10000 / count)
  return Array.from({ length: count }, (_, i) => ((base + (i < 10000 % count ? 1 : 0)) / 100).toFixed(2))
}
export function metricText(metric: Metric | undefined, percent = false): string {
  if (!metric || metric.value === null || !Number.isFinite(metric.value)) return '—'
  return `${(metric.value * (percent ? 100 : 1)).toLocaleString(undefined, { maximumFractionDigits: 3 })}${percent ? '%' : ''}`
}


export type CompositionWindow = { start_time_ms: number; end_time_ms: number }
export type SavedCompositionIdentity = {
  run_id: string; composition_output_hash: string; manifest_content_hash: string;
  result_package_hash: string; metric_contract_version: string
}
export type CompositionAnalysisSelection = {
  schema_version: 'strategy_composition_analysis_selection.v2';
  saved_composition_identity: SavedCompositionIdentity; available_window: CompositionWindow;
  interval_boundary: 'left_open_right_closed'; initial_allocation_fee_policy: 'no_initial_allocation_fee'
}
export type CompositionCalculation = {
  schema_version: 'strategy_composition_analysis.v2'; risk_free_rate_annual: number;
  minimum_acceptable_return_annual: number; interval_boundary: 'left_open_right_closed';
  initial_allocation_fee_policy: 'no_initial_allocation_fee'
}
export type CompositionAnalysisJob = {
  schema_version: 'strategy_composition_job.v2'; name: string;
  analysis_window: CompositionWindow; calculation: CompositionCalculation; benchmark?: CompositionBenchmarkRequest
} & ({ execution_mode: 'analyze_saved'; saved_composition_identity: SavedCompositionIdentity }
  | { execution_mode: 'reconfigure_new'; sources: CompositionJob['sources']; config: CompositionJob['config'] })
export type CompositionIntent = CompositionJob | CompositionAnalysisJob

const sourceIdentityKeys = ['run_id', 'candidate_id', 'result_hash', 'parameter_hash', 'data_version']
export function validateCompositionBenchmark(value: CompositionBenchmarkRequest): void {
  const exact = (candidate: object, keys: string[]) => Object.keys(candidate).sort().join('|') === keys.slice().sort().join('|')
  const digest = (candidate: unknown) => typeof candidate === 'string' && /^sha256:[0-9a-f]{64}$/.test(candidate)
  if (!value || typeof value !== 'object' || typeof value.kind !== 'string') throw new Error('分析基準契約無效 / Invalid benchmark request')
  if (value.kind === 'saved_strategy_nav') {
    const identity = value.identity
    if (!exact(value, ['kind', 'identity']) || !identity || !exact(identity, sourceIdentityKeys)
      || typeof identity.run_id !== 'string' || !/^[A-Za-z0-9_-]{1,128}$/.test(identity.run_id)
      || typeof identity.candidate_id !== 'string' || !identity.candidate_id
      || !digest(identity.result_hash) || !digest(identity.parameter_hash)
      || typeof identity.data_version !== 'string' || !/^mdbv3-sha256-[0-9a-f]{64}$/.test(identity.data_version)) throw new Error('分析基準契約無效 / Invalid benchmark request')
    return
  }
  if (value.kind === 'passive_total_return_price'
    && exact(value, ['kind', 'benchmark_id', 'attestation_content_hash'])
    && typeof value.benchmark_id === 'string' && /^[A-Za-z0-9_-]{1,128}$/.test(value.benchmark_id)
    && digest(value.attestation_content_hash)) return
  throw new Error('分析基準契約無效 / Invalid benchmark request')
}

export function isSavedCompositionParent(row: Pick<CatalogRun, 'workflow'>): boolean {
  return row.workflow === 'strategy_composition'
}

export function parseCompositionUtc(value: string): number {
  const match = /^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2})(?::(\d{2})(?:\.(\d{1,3}))?)?$/.exec(value)
  if (!match) throw new Error('請輸入完整 UTC 日期時間 / Enter a UTC datetime')
  const canonical = `${match[1]}T${match[2]}:${match[3] || '00'}.${(match[4] || '').padEnd(3, '0')}Z`
  const time = Date.parse(canonical)
  if (!Number.isSafeInteger(time) || new Date(time).toISOString() !== canonical) throw new Error('無效 UTC 日期時間 / Invalid UTC datetime')
  return time
}

export function validateCompositionAnalysis(job: CompositionAnalysisJob): void {
  const fail = () => { throw new Error('分析提交契約無效 / Invalid analysis request') }
  const exact = (value: object, keys: string[]) => value && Object.keys(value).sort().join('|') === keys.sort().join('|')
  const window = job.analysis_window, calc = job.calculation
  if (job.schema_version !== 'strategy_composition_job.v2' || typeof job.name !== 'string' || !job.name.trim() || job.name.trim().length > 120
    || !exact(window, ['start_time_ms', 'end_time_ms']) || !Number.isSafeInteger(window.start_time_ms)
    || !Number.isSafeInteger(window.end_time_ms) || window.start_time_ms > window.end_time_ms
    || !exact(calc, ['schema_version','risk_free_rate_annual','minimum_acceptable_return_annual','interval_boundary','initial_allocation_fee_policy'])
    || calc.schema_version !== 'strategy_composition_analysis.v2' || calc.interval_boundary !== 'left_open_right_closed'
    || calc.initial_allocation_fee_policy !== 'no_initial_allocation_fee'
    || ![calc.risk_free_rate_annual, calc.minimum_acceptable_return_annual].every(rate => typeof rate === 'number' && Number.isFinite(rate) && rate > -1)) fail()
  const keys = ['schema_version','name','execution_mode','analysis_window','calculation']
  const benchmarkKeys = [...keys, 'benchmark']
  if (job.benchmark !== undefined) validateCompositionBenchmark(job.benchmark)
  if (job.execution_mode === 'analyze_saved') {
    const identity = job.saved_composition_identity
    if (!exact(job, job.benchmark === undefined ? [...keys, 'saved_composition_identity'] : [...benchmarkKeys, 'saved_composition_identity']) || !identity
      || !exact(identity, ['run_id','composition_output_hash','manifest_content_hash','result_package_hash','metric_contract_version'])
      || typeof identity.run_id !== 'string' || !/^[A-Za-z0-9_-]{1,128}$/.test(identity.run_id)
      || ![identity.composition_output_hash, identity.manifest_content_hash, identity.result_package_hash].every(hash => typeof hash === 'string' && /^sha256:[0-9a-f]{64}$/.test(hash))
      || typeof identity.metric_contract_version !== 'string' || !identity.metric_contract_version || identity.metric_contract_version.length > 128) fail()
  } else if (job.execution_mode === 'reconfigure_new') {
    if (!exact(job, job.benchmark === undefined ? [...keys, 'sources','config'] : [...benchmarkKeys, 'sources','config']) || !job.config || job.config.schema_version !== 'strategy_composition.v1'
      || job.config.risk_free_rate_annual !== calc.risk_free_rate_annual || !Array.isArray(job.sources) || !job.sources.length || job.sources.length > 32
      || job.sources.some(row => !row.identity || !Number.isInteger(row.weight_bps) || row.weight_bps <= 0)
      || job.sources.reduce((sum,row) => sum + row.weight_bps, 0) !== 10000) fail()
  } else fail()
}

export function buildCompositionAnalysis(input: {
  operation: 'analyze_saved' | 'reconfigure_new'; name: string; start: string; end: string;
  riskFree: string; mar: string; selection?: CompositionAnalysisSelection; baseJob?: CompositionJob
  benchmark?: CompositionBenchmarkRequest
}): CompositionAnalysisJob {
  if (!input.riskFree.trim() || !input.mar.trim()) throw new Error('請填寫 rf/MAR / Enter rf and MAR')
  const common = {
    schema_version: 'strategy_composition_job.v2' as const, name: input.name.trim(),
    analysis_window: { start_time_ms: parseCompositionUtc(input.start), end_time_ms: parseCompositionUtc(input.end) },
    calculation: { schema_version: 'strategy_composition_analysis.v2' as const,
      risk_free_rate_annual: Number(input.riskFree) / 100, minimum_acceptable_return_annual: Number(input.mar) / 100,
      interval_boundary: 'left_open_right_closed' as const, initial_allocation_fee_policy: 'no_initial_allocation_fee' as const },
  }
  let job: CompositionAnalysisJob
  if (input.operation === 'analyze_saved') {
    const selection = input.selection
    if (!selection || selection.schema_version !== 'strategy_composition_analysis_selection.v2'
      || selection.interval_boundary !== common.calculation.interval_boundary
      || selection.initial_allocation_fee_policy !== common.calculation.initial_allocation_fee_policy) throw new Error('請先取得已驗證選擇 / Obtain a verified selection first')
    job = { ...common, ...(input.benchmark ? { benchmark: input.benchmark } : {}), execution_mode: 'analyze_saved', saved_composition_identity: { ...selection.saved_composition_identity } }
  } else {
    if (!input.baseJob) throw new Error('請先設定來源配置 / Configure sources first')
    job = { ...common, ...(input.benchmark ? { benchmark: input.benchmark } : {}), execution_mode: 'reconfigure_new', sources: input.baseJob.sources,
      config: { ...input.baseJob.config, risk_free_rate_annual: common.calculation.risk_free_rate_annual } }
  }
  validateCompositionAnalysis(job)
  return job
}
