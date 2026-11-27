import { useEffect, useMemo, useRef, useState } from 'react'

type CustomSelectOption = {
  value: string
  label: string
  title?: string
  group?: string
  shortLabel?: string
}

type CustomSelectProps = {
  value: string
  options: CustomSelectOption[]
  onChange: (value: string) => void
  onOpen?: () => void
  className?: string
  placeholder?: string
  redactValues?: boolean
  mosaic?: boolean
  wrapLabel?: boolean
  searchable?: boolean
  searchLabel?: string
  loading?: boolean
  loadingLabel?: string
}

export function CustomSelect({
  value,
  options,
  onChange,
  onOpen,
  className = '',
  placeholder = 'Select',
  redactValues = false,
  mosaic = false,
  wrapLabel = false,
  searchable = false,
  searchLabel = 'Search',
  loading = false,
  loadingLabel = 'Loading…',
}: CustomSelectProps) {
  const [open, setOpen] = useState(false)
  const [search, setSearch] = useState('')
  const rootRef = useRef<HTMLDivElement | null>(null)
  const triggerRef = useRef<HTMLButtonElement | null>(null)
  const selected = useMemo(() => options.find((option) => option.value === value), [options, value])
  const visible = useMemo(() => options.filter(option => `${option.group || ''} ${option.label}`.toLocaleLowerCase().includes(search.trim().toLocaleLowerCase())), [options, search])

  useEffect(() => {
    if (!open) return
    const handlePointerDown = (event: PointerEvent) => {
      if (!rootRef.current?.contains(event.target as Node)) setOpen(false)
    }
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') { setOpen(false); triggerRef.current?.focus() }
    }
    document.addEventListener('pointerdown', handlePointerDown)
    document.addEventListener('keydown', handleKeyDown)
    return () => {
      document.removeEventListener('pointerdown', handlePointerDown)
      document.removeEventListener('keydown', handleKeyDown)
    }
  }, [open])

  return (
    <div className={`custom-select ${open ? 'open' : ''} ${className}`.trim()} ref={rootRef}>
      <button
        type="button"
        ref={triggerRef}
        className="custom-select-trigger"
        aria-haspopup="listbox"
        aria-expanded={open}
        title={mosaic && redactValues ? undefined : selected?.title || selected?.label}
        onClick={() => { if (!open) { onOpen?.(); setSearch('') }; setOpen(!open) }}
      >
        <span className={`custom-select-label${wrapLabel ? ' custom-select-wrap' : ''}`} data-private-strategy={redactValues ? 'identity' : undefined}>
          {selected ? (selected.shortLabel || [selected.group, selected.label].filter(Boolean).join(' | ')) : placeholder}
        </span>
        <span className="custom-select-caret">v</span>
      </button>
      {open ? (
        <div className="custom-select-menu" role="listbox">
          {searchable && <input type="search" className="custom-select-search" aria-label={searchLabel} placeholder={searchLabel} value={search} onChange={event => setSearch(event.target.value)} />}
          {loading && !visible.length && <div className="custom-select-loading inline-loading" role="status">{loadingLabel}</div>}
          {visible.map((option, index) => (
            <div key={option.value}>
            {option.group && option.group !== visible[index - 1]?.group && <div className={`custom-select-group${redactValues ? ' mosaic-private-text' : ''}`} data-private-strategy={redactValues ? 'identity' : undefined}>{option.group}</div>}
            <button
              type="button"
              key={option.value}
              className={`custom-select-option ${option.value === value ? 'active' : ''}`}
              data-private-strategy={redactValues ? 'identity' : undefined}
              role="option"
              aria-selected={option.value === value}
              title={mosaic && redactValues ? undefined : option.title || option.label}
              onClick={() => {
                onChange(option.value)
                setOpen(false)
              }}
            >
              {option.label}
            </button>
            </div>
          ))}
        </div>
      ) : null}
    </div>
  )
}
