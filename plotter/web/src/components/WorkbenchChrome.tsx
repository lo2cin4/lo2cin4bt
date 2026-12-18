import { useEffect, useRef, useState } from 'react'
import { api } from '../api'
import logo from '../assets/titlebar-logo.png'
import { useNavigate } from '../routing'
import { useAppStore } from '../store'

type WindowCommand = 'window_minimize' | 'window_toggle_maximize' | 'window_close'
  | 'window_is_maximized' | 'window_start_dragging'

type Update = {
  status: 'ok' | 'offline' | 'updated'
  update_available?: boolean
  latest_version?: string
  release_notes?: string
  zip_asset_url?: string
  sha256_asset_url?: string
  new_version?: string
  restart_supported?: boolean
}

function PanelIcon({ right = false }: { right?: boolean }) {
  return (
    <svg viewBox="0 0 16 16" fill="none" aria-hidden="true" stroke="currentColor">
      <rect x="1.5" y="2.5" width="13" height="11" rx="1.5" />
      <path d={right ? 'M10.5 3v10' : 'M5.5 3v10'} />
    </svg>
  )
}

export function WorkbenchChrome({
  viewTitle, leftOpen, rightOpen, toggleLeft, toggleRight,
}: {
  viewTitle: string
  leftOpen: boolean
  rightOpen: boolean
  toggleLeft: () => void
  toggleRight: () => void
}) {
  const language = useAppStore((state) => state.language)
  const setLanguage = useAppStore((state) => state.setLanguage)
  const zh = language === 'zh-Hant'
  const navigate = useNavigate()
  const invoke = (window as Window & {
    __TAURI__?: { core?: { invoke: <T>(command: WindowCommand) => Promise<T> } }
  }).__TAURI__?.core?.invoke
  const [maximized, setMaximized] = useState(false)
  const [menuOpen, setMenuOpen] = useState(false)
  const [menuError, setMenuError] = useState('')
  const [update, setUpdate] = useState<Update>()
  const [pending, setPending] = useState<'check' | 'apply'>()
  const [updateError, setUpdateError] = useState('')
  const [windowError, setWindowError] = useState('')
  const menu = useRef<HTMLDivElement>(null)
  const menuButton = useRef<HTMLButtonElement>(null)

  useEffect(() => {
    if (!invoke) return
    let active = true
    let frame = 0
    const sync = () => {
      cancelAnimationFrame(frame)
      frame = requestAnimationFrame(() => {
        invoke<boolean>('window_is_maximized').then((value) => {
          if (active) setMaximized(value)
        }).catch(() => {})
      })
    }
    sync()
    window.addEventListener('resize', sync)
    return () => {
      active = false
      cancelAnimationFrame(frame)
      window.removeEventListener('resize', sync)
    }
  }, [invoke])

  useEffect(() => {
    if (!menuOpen) return
    const dismiss = (event: PointerEvent) => {
      if (event.target instanceof Node && !menu.current?.contains(event.target)) setMenuOpen(false)
    }
    const escape = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        setMenuOpen(false)
        menuButton.current?.focus()
      }
    }
    document.addEventListener('pointerdown', dismiss)
    document.addEventListener('keydown', escape)
    return () => {
      document.removeEventListener('pointerdown', dismiss)
      document.removeEventListener('keydown', escape)
    }
  }, [menuOpen])

  async function openFolder(target: 'configs' | 'outputs') {
    setMenuError('')
    try {
      await api.openFolder({ target })
      setMenuOpen(false)
    } catch {
      setMenuError(zh ? '無法開啟資料夾。' : 'Could not open the folder.')
    }
  }

  async function requestUpdate(action: 'check' | 'apply') {
    setPending(action)
    setUpdateError('')
    try {
      const response = await fetch('/api/app/update-' + action, action === 'apply' ? {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ expected_version: update?.latest_version }),
      } : { cache: 'no-store' })
      const data = await response.json()
      if (!response.ok) {
        setUpdateError(response.status === 409
          ? (zh ? '請使用免安裝版，並等候所有工作完成。' : 'Use the portable app and wait for jobs to finish.')
          : (zh ? '更新失敗。請重新檢查版本。' : data.detail || 'Update failed. Check again.'))
      } else {
        setUpdate(data)
      }
    } catch {
      setUpdateError(zh ? '無法連線，請稍後再試。' : 'Could not connect. Try again later.')
    } finally {
      setPending(undefined)
    }
  }

  function controlWindow(command: WindowCommand) {
    invoke?.<boolean>(command).then((value) => {
      setWindowError('')
      if (command === 'window_toggle_maximize') setMaximized(value)
    }).catch(() => setWindowError(zh ? '無法操作視窗。' : 'Window action unavailable.'))
  }

  const leftLabel = zh ? '切換左側導覽欄 (Ctrl+B)' : 'Toggle left sidebar (Ctrl+B)'
  const rightLabel = zh ? '切換 AI Copilot 側欄 (Ctrl+L)' : 'Toggle AI Copilot panel (Ctrl+L)'
  const menuLabel = (zh ? '應用程式選單' : 'App menu') +
    (update?.update_available ? (zh ? ' · 有新版本' : ' · Update available') : '')
  const backLabel = zh ? '上一頁' : 'Back'
  const forwardLabel = zh ? '下一頁' : 'Forward'
  const minimizeLabel = zh ? '最小化' : 'Minimize'
  const maximizeLabel = maximized ? (zh ? '還原視窗' : 'Restore') : (zh ? '最大化' : 'Maximize')
  const closeLabel = zh ? '關閉視窗' : 'Close'

  return (
    <header className="workbench-chrome">
      <div className="chrome-app" ref={menu}>
        <button type="button" ref={menuButton} title={menuLabel} aria-label={menuLabel}
          aria-controls="chrome-app-menu" aria-expanded={menuOpen} onClick={() => setMenuOpen(!menuOpen)}>
          <img src={logo} alt="" draggable={false} /><span aria-hidden="true">⌄</span>
          {update?.update_available && <span aria-hidden="true" style={{ color: '#c89d50' }}>●</span>}
        </button>
        {menuOpen && (
          <div className="chrome-menu" id="chrome-app-menu">
            <button type="button" onClick={() => window.location.reload()}>{zh ? '重新載入' : 'Reload'}</button>
            <button type="button" onClick={() => void openFolder('configs')}>{zh ? '開啟設定資料夾' : 'Open configs folder'}</button>
            <button type="button" onClick={() => void openFolder('outputs')}>{zh ? '開啟輸出資料夾' : 'Open outputs folder'}</button>
            <button type="button" onClick={() => {
              setLanguage(zh ? 'en' : 'zh-Hant')
              setMenuOpen(false)
            }}>{zh ? '語言 · English' : 'Language · 繁體中文'}</button>
            <button type="button" disabled={!!pending || update?.status === 'updated'}
              onClick={() => void requestUpdate('check')}>
              {pending === 'check' ? (zh ? '正在檢查…' : 'Checking…') : (zh ? '檢查更新' : 'Check for updates')}
            </button>
            {(update || updateError) && (
              <div aria-live="polite" style={{ width: 288, padding: '8px 10px', whiteSpace: 'normal',
                overflowWrap: 'anywhere', lineHeight: 1.55, borderTop: 'var(--edge)' }}>
                {update?.status === 'offline' && (zh ? '暫時無法檢查更新。' : 'Unable to check for updates right now.')}
                {update?.status === 'ok' && !update.update_available && (zh ? '已是最新版本。' : 'You’re up to date.')}
                {update?.update_available && <>
                  <strong style={{ color: 'var(--gold-soft)' }}>
                    {zh ? '有新版本' : 'Update available'} · v{update.latest_version}
                  </strong>
                  {update.release_notes && <div style={{ maxHeight: '18vh', overflowY: 'auto',
                    whiteSpace: 'pre-wrap', marginTop: 6 }}>{update.release_notes}</div>}
                  {update.zip_asset_url && update.sha256_asset_url ? <>
                    <p>{zh ? '原地更新後會重新啟動。outputs/ 的回測、workspace/ 的設定和 copilot/ 的資料均會保留。'
                      : 'The app will restart in this folder. Backtests in outputs/, configs in workspace/ and copilot/ data stay untouched.'}</p>
                    <button type="button" disabled={!!pending} onClick={() => void requestUpdate('apply')}
                      style={{ background: '#56411f', color: '#ffe3ae', borderRadius: 4 }}>
                      {pending === 'apply' ? (zh ? '正在更新…' : 'Updating…') : (zh ? '立即更新' : 'Update now')}
                    </button>
                  </> : <p>{zh ? '尚未提供安裝檔或校驗碼。' : 'The ZIP or checksum is unavailable.'}</p>}
                </>}
                {update?.status === 'updated' && <>v{update.new_version} · {update.restart_supported
                  ? (zh ? '正在重新啟動…' : 'Restarting…')
                  : (zh ? '更新完成，請重新啟動。' : 'Updated. Restart the app.')}</>}
                {updateError && <div role="alert">{updateError}</div>}
              </div>
            )}
            {menuError && <span role="alert">{menuError}</span>}
            <small>lo2cin4bt v3.0.0 · Pure Rust Core</small>
          </div>
        )}
      </div>
      <button type="button" title={leftLabel} aria-label={leftLabel} aria-controls="workbench-sidebar"
        aria-pressed={leftOpen} onClick={toggleLeft}><PanelIcon /></button>
      <button type="button" title={backLabel} aria-label={backLabel} onClick={() => navigate(-1)}>←</button>
      <button type="button" title={forwardLabel} aria-label={forwardLabel} onClick={() => navigate(1)}>→</button>
      <div className="chrome-drag" onMouseDown={(event) => {
        if (!invoke || event.button !== 0 || (event.detail !== 1 && event.detail !== 2) ||
            (event.target as Element).closest('button,a,input,select,textarea,[contenteditable]')) return
        event.preventDefault()
        controlWindow(event.detail === 2 ? 'window_toggle_maximize' : 'window_start_dragging')
      }}>
        <span>lo2cin4bt / {viewTitle}</span>
      </div>
      <button className="chrome-copilot" type="button" title={rightLabel} aria-label={rightLabel}
        aria-controls="copilot-panel" aria-pressed={rightOpen} onClick={toggleRight}><PanelIcon right /></button>
      {invoke && (
        <div className="chrome-window-buttons">
          <button type="button" title={minimizeLabel} aria-label={minimizeLabel} onClick={() => controlWindow('window_minimize')}>
            <svg viewBox="0 0 16 16" fill="none" stroke="currentColor" aria-hidden="true"><path d="M3 8.5h10" /></svg>
          </button>
          <button type="button" title={maximizeLabel} aria-label={maximizeLabel} onClick={() => controlWindow('window_toggle_maximize')}>
            <svg viewBox="0 0 16 16" fill="none" stroke="currentColor" aria-hidden="true">
              <path d={maximized ? 'M5.5 3.5h7v7h-2m-7-5h7v7h-7z' : 'M3.5 3.5h9v9h-9z'} />
            </svg>
          </button>
          <button className="chrome-close" type="button" title={closeLabel} aria-label={closeLabel} onClick={() => controlWindow('window_close')}>
            <svg viewBox="0 0 16 16" fill="none" stroke="currentColor" aria-hidden="true"><path d="m4 4 8 8m0-8-8 8" /></svg>
          </button>
        </div>
      )}
      {windowError && <div className="chrome-error" role="alert">{windowError}</div>}
    </header>
  )
}
