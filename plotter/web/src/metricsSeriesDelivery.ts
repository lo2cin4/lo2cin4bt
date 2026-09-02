export const METRICS_SERIES_CONFIRM_THRESHOLD = 10
export const METRICS_SERIES_REQUEST_BATCH_SIZE = 8

export type MetricsSeriesPayload = {
  series?: any[]
  benchmark_series?: any
  data_delivery?: Record<string, unknown>
  [key: string]: any
}

export function uniqueMetricsSeriesIds(candidateIds: string[]): string[] {
  return [...new Set(candidateIds.map((value) => String(value)).filter(Boolean))]
}

export function chunkMetricsSeriesIds(candidateIds: string[]): string[][] {
  const uniqueIds = uniqueMetricsSeriesIds(candidateIds)
  const batches: string[][] = []
  for (let index = 0; index < uniqueIds.length; index += METRICS_SERIES_REQUEST_BATCH_SIZE) {
    batches.push(uniqueIds.slice(index, index + METRICS_SERIES_REQUEST_BATCH_SIZE))
  }
  return batches
}

export function mergeMetricsSeriesPayloads(payloads: MetricsSeriesPayload[]): MetricsSeriesPayload {
  const first = payloads[0] || {}
  const series = payloads.flatMap((payload) => Array.isArray(payload.series) ? payload.series : [])
  const benchmark = payloads.find((payload) => payload.benchmark_series)?.benchmark_series ?? null
  return {
    ...first,
    series,
    benchmark_series: benchmark,
    data_delivery: {
      ...(first.data_delivery || {}),
      candidate_count: series.length,
      request_batch_count: payloads.length,
    },
  }
}

export function shouldConfirmMetricsSeriesSelection(candidateIds: string[]): boolean {
  return uniqueMetricsSeriesIds(candidateIds).length > METRICS_SERIES_CONFIRM_THRESHOLD
}
