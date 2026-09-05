import type { MetricsOverviewPayloadV1 } from './contracts.generated'
import type { Paged, CatalogRun, Candidate, Selection, CompositionJob, CompositionResult, CompositionCharts, TablePage } from './pages/compositionModel'
import { chunkMetricsSeriesIds, mergeMetricsSeriesPayloads } from './metricsSeriesDelivery'

const API_BASE = '/api/app'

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

async function requestJson<T>(path: string, method: string, payload?: unknown, headers?: Record<string, string>): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    method,
    headers: { 'Content-Type': 'application/json', ...headers },
    body: payload === undefined ? undefined : JSON.stringify(payload),
  })
  if (!response.ok) {
    const error = await readApiError(response)
    throw new AppApiError(path, response.status, error.code, error.detail)
  }
  return response.json() as Promise<T>
}

export const api = {
  compositionCatalog: (kind: string, q: string, page: number, signal?: AbortSignal, includeHistory = false) =>
    getJson<Paged<CatalogRun>>(`/compositions/catalog?${new URLSearchParams({ kind, q, page: String(page), include_history: String(includeHistory) })}`, signal),
  compositionCandidates: (runId: string, q: string, page: number, signal?: AbortSignal) =>
    getJson<Paged<Candidate>>(`/compositions/sources/${encodeURIComponent(runId)}/candidates?${new URLSearchParams({ q, page: String(page) })}`, signal),
  compositionSelection: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<Selection>(`/compositions/sources/${encodeURIComponent(runId)}/selection?${new URLSearchParams({ candidate_id: candidateId })}`, signal),
  createComposition: (job: CompositionJob, key: string) => requestJson<{ batch_id: string; status: string }>('/compositions', 'POST', job, { 'Idempotency-Key': key }),
  compositionResult: (runId: string, signal?: AbortSignal) => getJson<CompositionResult>(`/compositions/${encodeURIComponent(runId)}`, signal),
  compositionCharts: (runId: string, signal?: AbortSignal) => getJson<CompositionCharts>(`/compositions/${encodeURIComponent(runId)}/charts`, signal),
  compositionTable: (runId: string, role: string, page: number, pageSize: number, signal?: AbortSignal) =>
    getJson<TablePage>(`/compositions/${encodeURIComponent(runId)}/tables/${encodeURIComponent(role)}?page=${page}&page_size=${pageSize}`, signal),
  compositionDownload: (runId: string, role: string) => `${API_BASE}/compositions/${encodeURIComponent(runId)}/tables/${encodeURIComponent(role)}/download`,
  commandCenter: () => getJson<any>('/command-center'),
  runCenterConfigs: () => getJson<any>('/run-center/configs'),
  openFolder: (payload: { target: string }) =>
    postJson<any>('/folders/open', payload),
  openWorkspace: (payload: { target: string }) =>
    postJson<any>('/workspace/open', payload),
  createBatch: (payload: { module: string; config_paths: string[] }) =>
    postJson<any>('/batches', payload),
  getBatch: (batchId: string) => getJson<any>(`/batches/${batchId}`),
  cancelBatch: (batchId: string) => postJson<any>(`/batches/${batchId}/cancel`, {}),
  metricsRuns: () => getJson<any[]>('/metrics/runs'),
  captureScreenshotBundle: (payload: { run_id: string; backtest_id: string; mosaic: boolean }) =>
    postJson<any>('/screenshots', payload),
  wfaRuns: () => getJson<any[]>('/wfa/runs'),
  statRuns: () => getJson<any[]>('/statanalyser/runs'),
  metricsOverview: (runId: string, signal?: AbortSignal) =>
    getJson<MetricsOverviewPayloadV1>(`/metrics/${runId}/overview`, signal),
  metricsPortfolioRun: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<any>(`/metrics/${runId}/portfolio-runs/${encodeURIComponent(candidateId)}`, signal),
  metricsSeries: async (runId: string, candidateIds: string[], signal?: AbortSignal) => {
    const payloads = []
    const batches = chunkMetricsSeriesIds(candidateIds)
    for (let batchIndex = 0; batchIndex < batches.length; batchIndex += 1) {
      const batch = batches[batchIndex]
      payloads.push(await getJson<any>(
        `/metrics/${runId}/series?candidate_ids=${batch.map((value) => encodeURIComponent(value)).join(',')}&include_benchmark=${batchIndex === 0}`,
        signal,
      ))
    }
    return mergeMetricsSeriesPayloads(payloads)
  },
  parameterMatrix: (runId: string) =>
    getJson<any>(`/metrics/${runId}/parameter-matrix`),
  parameterMatrixCandidateDetail: (runId: string, candidateId: string, signal?: AbortSignal) =>
    getJson<any>(`/metrics/${runId}/parameter-matrix/candidates/${encodeURIComponent(candidateId)}/detail`, signal),
  parameterMatrixCandidateDetailRawUrl: (runId: string, candidateId: string) =>
    `${API_BASE}/metrics/${runId}/parameter-matrix/candidates/${encodeURIComponent(candidateId)}/detail/raw`,
  parameterMatrixReviewPreview: (
    runId: string,
    payload: {
      acceptance?: Record<string, unknown>
      ranking?: Record<string, unknown>
    },
  ) => postJson<any>(`/metrics/${runId}/parameter-matrix/review-preview`, payload),
  listParameterReviewTemplates: () =>
    getJson<any>('/parameter-review/templates'),
  saveParameterReviewTemplate: (payload: {
    name: string
    acceptance?: Record<string, unknown>
    ranking?: Record<string, unknown>
  }) => postJson<any>('/parameter-review/templates', payload),
  deleteParameterReviewTemplate: (name: string) =>
    requestJson<any>('/parameter-review/templates', 'DELETE', { name }),
  setDefaultParameterReviewTemplate: (name: string) =>
    requestJson<any>('/parameter-review/templates/default', 'PUT', { name }),
  wfaDashboard: (runId: string) => getJson<any>(`/wfa/${runId}/dashboard`),
  backtestDetail: (runId: string, backtestId: string, signal?: AbortSignal) =>
    getJson<any>(`/backtests/${runId}/${backtestId}`, signal),
  backtestDetailSection: (
    runId: string,
    backtestId: string,
    section: string,
    page = 1,
    pageSize = 50,
    signal?: AbortSignal,
  ) => getJson<any>(
    `/backtests/${runId}/${backtestId}/sections/${encodeURIComponent(section)}?page=${page}&page_size=${pageSize}`,
    signal,
  ),
  backtestCsvUrl: (runId: string, backtestId: string) =>
    `${API_BASE}/backtests/${runId}/${backtestId}/export.csv`,
  backtestRawUrl: (runId: string, backtestId: string) =>
    `${API_BASE}/backtests/${runId}/${backtestId}/export.raw`,
  statanalyserSummary: (runId: string) =>
    getJson<any>(`/statanalyser/${runId}`),
}

export const createBatchSocket = (batchId: string): WebSocket =>
  new WebSocket(`${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.host}${API_BASE}/batches/${batchId}/stream`)
