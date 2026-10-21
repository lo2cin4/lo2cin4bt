import type { PinnedTradeMarker } from '../tradeMarkers'
import type { CashFinancialRow } from '../api'

type Props = {
  marker: PinnedTradeMarker | null
  language: 'en' | 'zh-Hant'
  financialRecord?: CashFinancialRow | null
  nativeLines?: string[]
}

function financialFieldLabel(key: string, language: 'en' | 'zh-Hant'): string {
  if (key.startsWith('price_')) return language === 'zh-Hant' ? '價格原子（尺度未提供）' : 'Raw price atoms (scale unavailable)'
  if (key.startsWith('quantity_')) return language === 'zh-Hant' ? '數量原子（尺度未提供）' : 'Raw quantity atoms (scale unavailable)'
  if (key.startsWith('fee_') || key.startsWith('cash_') || key.startsWith('reserved_')) return language === 'zh-Hant' ? '貨幣原子（尺度未提供）' : 'Raw money atoms (scale unavailable)'
  return language === 'zh-Hant' ? key + '（原始原子）' : key + ' (raw atoms)'
}

function financialUnitNotice(row: CashFinancialRow, language: 'en' | 'zh-Hant'): string {
  const atomFields = Object.keys(row).filter((key) => (key.endsWith('_decimal') || key.endsWith('_atoms')) && row[key] !== null)
  const scales = [
    ['price_scale', row.price_scale],
    ['quantity_scale', row.quantity_scale],
    ['money_scale', row.money_scale],
  ].filter(([, value]) => value !== undefined && value !== null)
  const units = [
    ['price_unit', row.price_unit],
    ['quantity_unit', row.quantity_unit],
    ['money_unit', row.money_unit],
  ].filter(([, value]) => value !== undefined && value !== null && String(value).trim())
  const currency = row.currency ?? row.settlement_currency
  if (!atomFields.length && !scales.length && !units.length && !currency) {
    return language === 'zh-Hant'
      ? '金融單位 metadata 未提供；保留 producer 原始字串，未做貨幣換算。'
      : 'Financial unit metadata is unavailable; producer strings are shown without currency conversion.'
  }
  const metadata = [
    ...scales.map(([key, value]) => key + '=' + String(value)),
    ...units.map(([key, value]) => key + '=' + String(value)),
    currency ? 'currency=' + String(currency) : null,
  ].filter((value): value is string => Boolean(value))
  if (atomFields.length && !metadata.length) {
    return language === 'zh-Hant'
      ? '原始 atoms；scale / unit metadata 未提供，未換算成貨幣價格。'
      : 'Raw atoms; scale and unit metadata are unavailable, so no currency price is inferred.'
  }
  return (language === 'zh-Hant' ? 'Producer unit metadata：' : 'Producer unit metadata: ') + metadata.join(', ')
}

export function TradeMarkerInfoPanel({ marker, language, financialRecord = null, nativeLines = [] }: Props) {
  const markerLines = marker?.text
    ? String(marker.text).split(/<br\s*\/?>/i)
    : []
  const exactFinancialFields = financialRecord
    ? Object.entries(financialRecord)
      .filter(([key, value]) => (key.endsWith('_decimal') || key.endsWith('_atoms')) && value !== null)
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([key, value]) => financialFieldLabel(key, language) + ': ' + String(value))
    : []
  const orderIdLine = financialRecord
    && ['accepted_order', 'fill'].includes(financialRecord.event_kind)
    ? `order_id: ${typeof financialRecord.order_id === 'string' && financialRecord.order_id.trim()
      ? financialRecord.order_id
      : language === 'zh-Hant' ? '未提供' : 'not provided'}`
    : null
  const financialLines = financialRecord
    ? [financialUnitNotice(financialRecord, language),
      `stable_event_id: ${financialRecord.stable_event_id}`,
      ...(orderIdLine ? [orderIdLine] : []),
      `event_order: ${String(financialRecord.event_order)}`,
      `event_kind: ${financialRecord.event_kind}`,
      `effective_time_decimal: ${financialRecord.effective_time_decimal}`,
      `sequence_decimal: ${financialRecord.sequence_decimal}`,
      ...exactFinancialFields,
    ]
    : []
  const visibleLines = [...markerLines, ...financialLines, ...nativeLines].filter((line) => line.trim())
  const title = financialRecord
    ? language === 'zh-Hant' ? '逐筆金融事件' : 'Financial event details'
    : language === 'zh-Hant' ? '交易圖示資料' : 'Trade marker details'
  const emptyText = language === 'zh-Hant'
    ? '移到或點擊圖上的交易圖示，這裡會顯示時間、資產、動作、價格、權重與原因。'
    : 'Hover or click a trade marker to show time, asset, action, price, weight, and reason here.'

  return (
    <div className={`trade-marker-info-panel${visibleLines.length ? '' : ' trade-marker-info-panel-empty'}`} role="status" aria-live="polite">
      <div className="trade-marker-info-panel-title">{title}</div>
      {visibleLines.length ? (
        <div className="trade-marker-info-lines">
          {visibleLines.map((line, index) => (
            <span key={`${line}-${index}`} className="trade-marker-info-line">{line}</span>
          ))}
        </div>
      ) : (
        <div className="trade-marker-info-empty-text">{emptyText}</div>
      )}
    </div>
  )
}
