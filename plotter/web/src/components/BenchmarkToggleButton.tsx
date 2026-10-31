import type { Language } from '../i18n'

type BenchmarkToggleButtonProps = {
  marketReference?: boolean
  visible: boolean
  language: Language
  onChange: (visible: boolean) => void
}

export function BenchmarkToggleButton({ visible, language, onChange, marketReference=false }: BenchmarkToggleButtonProps) {
  const label=marketReference
    ? language==='zh-Hant'?'市場價格線':'Market price curve'
    : language==='zh-Hant'?'基準曲線':'Benchmark curve'
  const action=(language==='zh-Hant'?(visible?'隱藏':'顯示'):(visible?'Hide ':'Show '))+label

  return (
    <button
      type="button"
      className={`benchmark-toggle-button${visible ? ' active' : ''}`}
      aria-pressed={visible}
      aria-label={action}
      title={action}
      onClick={() => onChange(!visible)}
    >
      <span aria-hidden="true">{visible?'☑':'☐'}</span> {label}
    </button>
  )
}
