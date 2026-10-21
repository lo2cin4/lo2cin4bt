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
