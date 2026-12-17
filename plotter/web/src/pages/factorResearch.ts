import { readJsonResponse } from '../api'

type Artifact = { path: string; row_count: number; content_hash: string }
type StudyRef = { study_id: string; signal_id: string; model_kind: string; preset: string | null; created_at: string }

export type FactorOverview = {
  presets: { id: 'btc' | 'etfs'; symbols: string[]; calendar: string }[]
  factors: (Artifact & { factor_id: string; clock: string })[]
  signals: (Artifact & { signal_id: string; model_kind: string; study_id: string | null })[]
  studies: StudyRef[]
}

export type FactorBatch = {
  batch_id: string
  module: string
  status: string
  jobs: { run_id: string | null; status: string; error: string | null }[]
}

type Metric = number | null
type Oos = { count: number; ic: Metric; mse: Metric; hit_rate: Metric }
type Evaluation = {
  decay: {
    horizon: number
    pearson: { count: number; mean: Metric; icir: Metric }
    spearman: { mean: Metric }
    quantiles: { monotonicity: Metric; spread: number } | null
  }[]
  stationarity: Record<string, { adf_t: Metric; kpss_level: Metric }>
}
type Diagnostic = {
  hrp: {
    weights: number[]
    merges: { left: number; right: number; distance: number }[]
  } | null
  vif: ('collinear' | { finite: number })[] | null
  granger: ({ f_statistic: number } | null)[]
}

export type Study = {
  manifest: {
    signal_id: string; model_kind: string; model_hash: string; trial_count: number
    dataset_sha256: string; fold_policy: { holdout_start_ts: number }; holdout_sealed: boolean
  }
  receipt: {
    model_hash: string; trial_count: number; seal: { dataset_sha256: string; holdout_start_ts: number }
  }
  factor_ids: string[]
  factor_eval: Evaluation[]
  diagnostics: Record<string, Diagnostic>
  importance: { mdi: number[]; mda: number[]; sfi: number[] } | null
  oos: { development: Oos; holdout: Oos }
  anti_overfitting: {
    psr: Metric; dsr: Metric; pbo: Metric; fdr: Metric; comparison_count: number
    sessions: number; trial_count: number; pbo_sessions: number
  }
  backtest: {
    start_equity: number; final_equity: number; total_return: number; active_rebalances: number
    average_turnover: number; average_gross_exposure: number; intraday_max_drawdown: Metric
    daily_events: { date: string; equity_after_trade: number }[]
  }
}

async function research<T>(path: string, init: RequestInit) {
  const url = '/api/factor-research/' + path
  return readJsonResponse<T>(await fetch(url, init), url)
}

export const factorApi = {
  overview: (signal: AbortSignal) => research<FactorOverview>('overview', { signal }),
  study: (id: string, signal: AbortSignal) => research<Study>('studies/' + encodeURIComponent(id), { signal }),
  // Forward the original JSON. An i64 timestamp or u64 seed can lose precision on a JS round trip.
  run: (body: string) => research<FactorBatch>('run', {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, body,
  }),
}

export function holdoutUsed({ manifest, receipt }: Study) {
  return manifest.holdout_sealed && receipt?.model_hash === manifest.model_hash
    && receipt?.trial_count === manifest.trial_count
    && receipt?.seal?.dataset_sha256 === manifest.dataset_sha256
    && receipt?.seal?.holdout_start_ts === manifest.fold_policy.holdout_start_ts
}

export function modelLabel(kind: string) {
  const names: Record<string, string> = { ridge: 'Ridge', lasso: 'Lasso', gbdt: 'GBDT', logistic: 'Logistic' }
  return kind.split('+').map(name => names[name] ?? name).join(' + ')
}
