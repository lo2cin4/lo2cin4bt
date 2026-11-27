import { useState, type ReactNode } from 'react'
import { api, AppApiError } from '../api'

type Props = { selectedPath: string | null; language: string; onSaved: () => void; children: ReactNode }

export function StrategyConfigEditor({ selectedPath, language, onSaved, children }: Props) {
  const zh = language === 'zh-Hant'
  const [path, setPath] = useState('')
  const [content, setContent] = useState('')
  const [openedHash, setOpenedHash] = useState('')
  const [checkedContent, setCheckedContent] = useState<string | null>(null)
  const [feedback, setFeedback] = useState('')
  const [busy, setBusy] = useState(false)
  const errorText = (error: unknown) => error instanceof AppApiError ? error.detail : error instanceof Error ? error.message : String(error)

  async function open() {
    if (!selectedPath) return
    setBusy(true); setFeedback('')
    try {
      const result = await api.readStrategyConfig(selectedPath)
      setPath(result.config_path); setContent(result.content); setOpenedHash(result.content_sha256); setCheckedContent(null)
    } catch (error) { setFeedback(errorText(error)) } finally { setBusy(false) }
  }

  async function check() {
    setBusy(true); setFeedback(''); setCheckedContent(null)
    try {
      await api.preflightStrategyConfig({ config_path: path, content })
      setCheckedContent(content)
      setFeedback(zh ? '設定通過靜態預檢，資料仍待核對。' : 'Static preflight passed; data checks are pending.')
    } catch (error) { setFeedback(errorText(error)) } finally { setBusy(false) }
  }

  async function save() {
    if (checkedContent !== content) return
    setBusy(true); setFeedback('')
    try {
      const result = await api.saveStrategyConfig({ config_path: path, content, expected_current_sha256: openedHash })
      setOpenedHash(result.content_sha256); setCheckedContent(null)
      setFeedback(zh ? `已儲存。原檔恢復位置：${result.backup_path || '無'}` : `Saved. Previous file: ${result.backup_path || 'none'}`)
      onSaved()
    } catch (error) { setFeedback(errorText(error)) } finally { setBusy(false) }
  }

  return <>
    <div className="selector-footer selector-header">
      {children}
      <button type="button" className="secondary-button" disabled={!selectedPath || busy || Boolean(path)} onClick={open}>
        {zh ? '編輯已選設定' : 'Edit selected config'}
      </button>
    </div>
    {!selectedPath && <span className="section-subtitle">{zh ? '選取一份回測設定即可編輯。' : 'Select one backtest config to edit.'}</span>}
    {path && <div style={{ display:'grid', gap:10, padding:16, border:'1px solid rgba(var(--brand-champagne-rgb),.3)', borderRadius:12 }}>
      <label htmlFor="strategy-config-editor-content" style={{ overflowWrap:'anywhere' }}>{zh ? '策略設定 JSON' : 'Strategy config JSON'} <span>{path}</span></label>
      <textarea id="strategy-config-editor-content" value={content} readOnly={busy} disabled={busy} spellCheck={false} rows={18} style={{ width:'100%', boxSizing:'border-box', padding:12, resize:'vertical', font:'0.85rem/1.5 monospace', color:'inherit', background:'rgba(0,0,0,.16)' }}
        onChange={(event) => { setContent(event.target.value); setCheckedContent(null); setFeedback('') }} />
      <div style={{ display:'flex', gap:8, flexWrap:'wrap' }}>
        <button type="button" className="ghost-button" disabled={busy} onClick={check}>{zh ? '預檢' : 'Preflight'}</button>
        <button type="button" className="run-submit-button" disabled={busy || checkedContent !== content} onClick={save}>{zh ? '儲存' : 'Save'}</button>
        <button type="button" className="ghost-button" disabled={busy} onClick={() => { setPath(''); setFeedback(''); setCheckedContent(null) }}>{zh ? '關閉' : 'Close'}</button>
      </div>
      {feedback && <p role="status">{feedback}</p>}
    </div>}
    {!path && feedback && <p role="alert">{feedback}</p>}
  </>
}
