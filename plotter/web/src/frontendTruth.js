const isFin = Number.isFinite

// Apply the sign after rounding in the requested unit, including percent.
export function formatTwoDecimals(value, percent = false, minimumFractionDigits = 2, locale) {
  if (!isFin(value)) return '—'
  return value.toLocaleString(locale, {
    style: percent ? 'percent' : 'decimal', minimumFractionDigits, maximumFractionDigits: 2,
    signDisplay: value > 0 ? 'auto' : 'exceptZero',
  })
}

export function toFiniteNumber(v) {
  if (typeof v === 'number') return isFin(v) ? v : null
  if (typeof v !== 'string') return null
  const s = v.trim()
  if (!s) return null
  const n = Number(s)
  return isFin(n) ? n : null
}

const isMissing = (v) => v == null || (typeof v === 'number' && !isFin(v))

export function compareNullable(a, b, dir = 'asc') {
  const am = isMissing(a), bm = isMissing(b)
  if (am && bm) return 0
  if (am) return 1
  if (bm) return -1
  const an = toFiniteNumber(a), bn = toFiniteNumber(b)
  const d = an !== null && bn !== null ? (an < bn ? -1 : an > bn ? 1 : 0) : (String(a) < String(b) ? -1 : String(a) > String(b) ? 1 : 0)
  return d === 0 ? 0 : dir === 'asc' ? d : -d
}

const ESC = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }
export const escapePlotlyText = (v) => v == null ? '' : String(v).replace(/[&<>"']/g, (c) => ESC[c])

export function safeIsoString(v) {
  const ms = toFiniteNumber(v)
  if (ms === null) return null
  const d = new Date(ms)
  if (!isFin(d.getTime())) return null
  try { return d.toISOString() } catch { return null }
}

export const safeUtcString = (v, fallback = '—') => {
  const iso = safeIsoString(v)
  return iso ? iso.replace('T', ' ').replace('.000Z', ' UTC') : fallback
}

export function parseNumericFilterInput(raw) {
  if (typeof raw !== 'string') return null
  const s = raw.trim()
  return !s || /^[+-]?\.?$/.test(s) ? null : toFiniteNumber(s)
}

export function passesNumericMinFilter(v, raw, divisor = 1) {
  const t = parseNumericFilterInput(raw)
  if (t === null) return true
  const n = toFiniteNumber(v)
  return n !== null && n >= t / divisor
}

export const shouldFetchSectionPage = (page, pageSize, limit = 50) => page > 1 || pageSize > limit
