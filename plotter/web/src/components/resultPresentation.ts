/** Display only. Never apply these helpers to API values or plot series. */
export function displayDecimal(value: string): string {
  const match = /^(-?)(\d+)(?:\.(\d+))?$/.exec(value)
  if (!match) return value
  const fraction = (match[3] || '').padEnd(3, '0')
  let cents = BigInt(match[2]) * 100n + BigInt(fraction.slice(0, 2))
  if (fraction[2] >= '5') cents += 1n
  return (match[1] && cents !== 0n ? '-' : '') + (cents / 100n).toString() + '.' + (cents % 100n).toString().padStart(2, '0')
}

export function shortTrackingId(value: string): string {
  return value.length > 32 ? value.slice(0, 12) + '…' + value.slice(-14) : value
}

export function ledgerValueLabel(key: string, value: unknown, language: string): string {
  if (value === null || value === undefined) return '—'
  if (language !== 'zh-Hant') return String(value)
  if (key === 'completed' && typeof value === 'boolean') return value ? '已平倉' : '未平倉'
  const labels: Record<string,string> = key === 'side'
    ? {buy:'買入',sell:'賣出',long:'做多',short:'做空'}
    : ['state','status'].includes(key)
      ? {accepted:'已接受',partiallyfilled:'部分成交',filled:'已成交',canceled:'已取消',cancelled:'已取消',rejected:'已拒絕',pending:'待處理',submitted:'已送出',open:'未平倉',closed:'已平倉'} : {}
  return labels[String(value).replace(/[_ -]/g,'').toLowerCase()] ?? String(value)
}
