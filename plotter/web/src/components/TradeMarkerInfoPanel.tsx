import type { PinnedTradeMarker } from '../tradeMarkers'
import type { CashFinancialRow } from '../api'

type Props = {
  marker: PinnedTradeMarker | null
  language: 'en' | 'zh-Hant'
  financialRecord?: CashFinancialRow | null
  nativeLines?: string[]
}

function financialFieldLabel(key: string, language: 'en' | 'zh-Hant'): string {
  if (key.startsWith('price_')) return language === 'zh-Hant' ? "價格" : "Price"
  if (key.startsWith('quantity_')) return language === 'zh-Hant' ? "數量" : "Quantity"
  if (key.startsWith('fee_') || key.startsWith('cash_') || key.startsWith('reserved_')) return language === 'zh-Hant' ? "金額" : "Amount"
  return language === 'zh-Hant' ? key + "（來源數值，未換算）" : key + " (source value, not converted)"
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
      ? "缺少數值換算資料，以下保留來源原值。"
      : "Conversion details are missing; original values are retained without currency conversion."
  }
  const metadata = [
    ...scales.map(([key, value]) => key + '=' + String(value)),
    ...units.map(([key, value]) => key + '=' + String(value)),
    currency ? 'currency=' + String(currency) : null,
  ].filter((value): value is string => Boolean(value))
  if (atomFields.length && !metadata.length) {
    return language === 'zh-Hant'
      ? "來源數值缺少換算資料，尚未換算為價格或金額。"
      : "Source values lack conversion details and have not been converted to prices or amounts."
  }
  return (language === 'zh-Hant' ? "數值單位資料：" : "Number units: ") + metadata.join(', ')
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
    ? `${language==='zh-Hant'?'訂單編號':'Order ID'}: ${typeof financialRecord.order_id === 'string' && financialRecord.order_id.trim()
      ? financialRecord.order_id
      : language === 'zh-Hant' ? '未提供' : 'not provided'}`
    : null
  const financialLines = financialRecord
    ? [financialUnitNotice(financialRecord, language),
      `${language==='zh-Hant'?'紀錄編號':'Record ID'}: ${financialRecord.stable_event_id}`,
      ...(orderIdLine ? [orderIdLine] : []),
      `${language==='zh-Hant'?'紀錄順序':'Record order'}: ${String(financialRecord.event_order)}`,
      `${language==='zh-Hant'?'紀錄類型':'Record type'}: ${financialRecord.event_kind}`,
      `${language==='zh-Hant'?'發生時間（原值）':'Occurrence time (original)'}: ${financialRecord.effective_time_decimal}`,
      `${language==='zh-Hant'?'來源順序':'Source sequence'}: ${financialRecord.sequence_decimal}`,
      ...exactFinancialFields,
    ]
    : []
  const visibleLines = [...markerLines, ...financialLines, ...nativeLines].filter((line) => line.trim())
  const title = financialRecord
    ? language === 'zh-Hant' ? "帳戶逐筆紀錄" : "Account records"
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
