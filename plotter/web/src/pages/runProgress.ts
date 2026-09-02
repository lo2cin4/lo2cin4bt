export type StructuredRunProgress = {
  schema_version?: unknown
  substep_current?: unknown
  substep_total?: unknown
  unit?: unknown
  unit_current?: unknown
  unit_total?: unknown
  rows_current?: unknown
  rows_total?: unknown
  subject?: unknown
  substep?: unknown
  status?: unknown
  failure_substep?: unknown
  last_successful_substep?: unknown
  message?: unknown
}

export function formatStructuredProgressLabel(
  progress: StructuredRunProgress | null | undefined,
  language: string,
): string | null {
  if (!progress || progress.schema_version !== 'run_progress.v1') return null
  const parts: string[] = []
  const substepCurrent = Number(progress.substep_current)
  const substepTotal = Number(progress.substep_total)
  if (Number.isFinite(substepCurrent) && Number.isFinite(substepTotal)) {
    parts.push(language === 'zh-Hant'
      ? `步驟 ${substepCurrent}/${substepTotal}`
      : `step ${substepCurrent}/${substepTotal}`)
  }
  const unit = String(progress.unit || '').trim()
  const unitCurrent = Number(progress.unit_current)
  const unitTotal = Number(progress.unit_total)
  if (unit && Number.isFinite(unitCurrent) && Number.isFinite(unitTotal)) {
    const unitLabel = language === 'zh-Hant'
      ? ({ page: '頁', batch: '批次', candidate: '候選', result: '結果', row: '行', table: '表' } as Record<string, string>)[unit] || unit
      : unit
    parts.push(`${unitLabel} ${unitCurrent}/${unitTotal}`)
  }
  const rowsCurrent = Number(progress.rows_current)
  const rowsTotal = Number(progress.rows_total)
  if (Number.isFinite(rowsCurrent) && rowsCurrent > 0) {
    parts.push(Number.isFinite(rowsTotal) && rowsTotal > 0 ? `rows ${rowsCurrent}/${rowsTotal}` : `rows ${rowsCurrent}`)
  }
  const subject = String(progress.subject || '').trim()
  if (subject) parts.push(subject)
  const substep = String(progress.substep || '').trim()
  const status = String(progress.status || '').toLowerCase()
  if (status === 'failed') {
    const failed = String(progress.failure_substep || substep).trim()
    const last = String(progress.last_successful_substep || '').trim()
    parts.push(language === 'zh-Hant'
      ? `失敗步驟 ${failed}${last ? `；最後完成 ${last}` : ''}`
      : `failed at ${failed}${last ? `; last completed ${last}` : ''}`)
  }
  const message = String(progress.message || '').trim()
  if (message) parts.push(message)
  return parts.join(' · ')
}
