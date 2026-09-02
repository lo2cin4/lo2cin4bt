export type SourceIdentity = {
  run_id: string; candidate_id: string; result_hash: string; parameter_hash: string; data_version: string
}
export type Selection = {
  identity: SourceIdentity; valuation_currency: string; period_seconds: number;
  daily: boolean; calendar_id: string; symbols: string[]
}
export type Allocation = Selection & { label: string; parameterLabel?: string; percent: string }
export type Paged<T> = { rows: T[]; page: number; page_size: number; total_rows: number }
export type CatalogRun = {
  run_id: string; label: string; candidate_count: number; created_at: string;
  series_id: string; series_status: 'verified' | 'isolated'; history_count: number;
  is_latest: boolean; series_rank: number; latest_run_id: string
}
export type Candidate = { candidate_id: string; label: string; parameters: Record<string, unknown>; parameter_status?: 'available' | 'fixed' | 'unavailable' }
export type Metric = { value: number | null; unavailable_reason: string | null }
export type Cell = string | number | null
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
  run_id: string; name: string; config: CompositionJob['config'];
  weights_bps: number[]; source_currencies: string[];
  sources: { identity: SourceIdentity; label: string }[];
  start_time_ms: number; end_time_ms: number; observation_count: number;
  aligned_period: { kind: string; seconds?: number; months?: number };
  metrics: Record<string, Metric>; trade_statistics: Record<string, Metric | number | string | number[]>;
  cash_attribution: Record<string, Metric | number | string | number[]>;
  cumulative_sleeve_pnl: number[]; variance_contributions: Metric[]; total_rebalance_fees: number;
  tables: Record<string, { row_count: number }>
}
export type CompositionCharts = {
  equity: Record<string, number | null>[]; sleeves: Record<string, number>[];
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
