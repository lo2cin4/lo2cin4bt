import { useEffect, useRef } from 'react'

import type { Language } from '../i18n'

export function MetricsSeriesConfirmDialog({
  count,
  language,
  onCancel,
  onConfirm,
  inline = false,
}: {
  count: number
  language: Language
  onCancel: () => void
  onConfirm: () => void
  inline?: boolean
}) {
  const cancelButtonRef = useRef<HTMLButtonElement>(null)

  useEffect(() => {
    cancelButtonRef.current?.focus()
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') onCancel()
    }
    window.addEventListener('keydown', handleKeyDown)
    return () => window.removeEventListener('keydown', handleKeyDown)
  }, [onCancel])

  return (
    <div className={inline ? "confirm-inline" : "confirm-modal-backdrop"} role="presentation" onMouseDown={inline ? undefined : onCancel}>
      <div
        className="confirm-modal"
        role="dialog"
        aria-modal={inline ? undefined : true}
        aria-labelledby="metrics-series-confirm-title"
        aria-describedby="metrics-series-confirm-copy"
        onMouseDown={(event) => event.stopPropagation()}
      >
        <div className="confirm-modal-kicker">
          {language === 'zh-Hant' ? '效能提示' : 'Performance Notice'}
        </div>
        <h2 id="metrics-series-confirm-title" className="confirm-modal-title">
          {language === 'zh-Hant' ? '確認顯示多條資金曲線' : 'Show many equity curves?'}
        </h2>
        <p id="metrics-series-confirm-copy" className="confirm-modal-copy">
          {language === 'zh-Hant'
            ? `一次顯示 ${count} 條資金曲線會增加瀏覽器記憶體及繪圖負荷，頁面可能變慢。確定仍要繼續？`
            : `Displaying ${count} equity curves at once increases browser memory and rendering load, and may slow the page. Continue?`}
        </p>
        <div className="confirm-modal-actions">
          <button ref={cancelButtonRef} type="button" className="ghost-button" onClick={onCancel}>
            {language === 'zh-Hant' ? '取消' : 'Cancel'}
          </button>
          <button type="button" className="confirm-modal-primary" onClick={onConfirm}>
            <span>{language === 'zh-Hant' ? `繼續顯示 ${count} 條` : `Show ${count} Curves`}</span>
            <span className="confirm-modal-primary-icon" aria-hidden="true">→</span>
          </button>
        </div>
      </div>
    </div>
  )
}
