import type { CompositionJob } from './compositionModel'

const STORAGE_KEY = 'lo2cin4bt.composition.pending.v1'
export type CompositionSubmission = { key: string; job: CompositionJob }

export function pendingComposition(storage: Storage): CompositionSubmission | null {
  const raw = storage.getItem(STORAGE_KEY)
  if (!raw) return null
  if (raw.length > 128 * 1024) throw new Error('待確認的組合提交紀錄過大，請先核對執行中心。')
  const saved = JSON.parse(raw) as CompositionSubmission
  if (!saved || typeof saved.key !== 'string' || !/^[A-Za-z0-9_-]{1,128}$/.test(saved.key)
    || saved.job?.schema_version !== 'strategy_composition_job.v1' || typeof saved.job.name !== 'string'
    || !saved.job.config || !Array.isArray(saved.job.sources) || saved.job.sources.length > 32
    || saved.job.sources.some(row => !row?.identity || typeof row.identity.candidate_id !== 'string' || typeof row.weight_bps !== 'number')) {
    throw new Error('待確認的組合提交紀錄無效，請先核對執行中心。')
  }
  return saved
}

export function prepareComposition(job: CompositionJob, storage: Storage): CompositionSubmission {
  const pending = pendingComposition(storage)
  if (pending) {
    if (JSON.stringify(pending.job) !== JSON.stringify(job)) {
      throw new Error('仍有待確認的組合提交。請重新整理以重試或核對原提交，之後才建立新組合。')
    }
    return pending
  }
  return { key: crypto.randomUUID(), job }
}

export function saveCompositionSubmission(value: CompositionSubmission, storage: Storage): void {
  const data = JSON.stringify(value)
  if (new TextEncoder().encode(data).length > 128 * 1024) throw new Error('組合提交超出容量限制。')
  // Storage failure stops submission: sending without a recoverable intent
  // would make a refresh indistinguishable from a deliberately new operation.
  storage.setItem(STORAGE_KEY, data)
}

export function clearCompositionSubmission(key: string, storage: Storage): void {
  if (pendingComposition(storage)?.key === key) storage.removeItem(STORAGE_KEY)
}
