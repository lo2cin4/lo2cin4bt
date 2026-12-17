import { useEffect, useRef, useState } from 'react'

import { useAppStore } from '../store'
import { useRouterState } from '../routing'
import { canDetectCopilotModels, selectCopilotModel, useCopilotModels } from './useCopilotModels'

const COPILOT_STYLES = `
.copilot-dock{position:fixed;top:var(--chrome-height,0px);right:0;bottom:0;z-index:45;background:linear-gradient(180deg,#111319 0%,#0a0b0f 100%);border-left:1px solid rgba(214,178,103,.24);box-shadow:-10px 0 32px rgba(0,0,0,.45);display:flex;flex-direction:column;color:#f3f1eb;transition:transform .18s ease,visibility .18s}
.copilot-dock[aria-hidden=true]{transform:translateX(100%);visibility:hidden}
@media(prefers-reduced-motion:reduce){.copilot-dock{transition:none}}
.copilot-resizer{position:absolute;top:0;left:-4px;bottom:0;width:8px;cursor:col-resize;z-index:50}
.copilot-resizer:hover,.copilot-resizer.dragging{background:rgba(214,178,103,.32)}
@media (max-width:1079px){.copilot-dock{width:min(420px,94vw)!important;box-shadow:-18px 0 48px rgba(0,0,0,.72)}}
.copilot-header{padding:14px 16px;border-bottom:1px solid rgba(255,255,255,.08);display:flex;align-items:center;justify-content:space-between;gap:10px}
.copilot-title-group{display:flex;flex-direction:column;gap:3px;min-width:0}
.copilot-title-row{display:flex;align-items:center;gap:8px;font-size:15px;font-weight:700;letter-spacing:-.01em}
.copilot-badge{font-size:10px;font-weight:600;letter-spacing:.06em;text-transform:uppercase;padding:2px 7px;border-radius:999px;background:rgba(214,178,103,.14);border:1px solid rgba(214,178,103,.34);color:#f3dba2}
.copilot-sub{font-size:11px;color:#9398a6;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.copilot-header-actions{display:flex;align-items:center;gap:6px}
.copilot-icon-btn{border:1px solid rgba(255,255,255,.12);background:rgba(255,255,255,.04);color:#e4e1d8;border-radius:8px;padding:6px 10px;font-size:12px;cursor:pointer}
.copilot-icon-btn:hover,.copilot-icon-btn.active{background:rgba(214,178,103,.14);border-color:rgba(214,178,103,.42);color:#f6e1ad}
.copilot-settings{padding:16px 18px;overflow-y:auto;display:flex;flex-direction:column;gap:12px;flex:1}
.copilot-field{display:flex;flex-direction:column;gap:5px}
.copilot-field label{font-size:11.5px;font-weight:600;color:#c8c4b8;display:flex;justify-content:space-between;align-items:center}
.copilot-field input,.copilot-field select{width:100%;padding:8px 10px;border-radius:8px;border:1px solid rgba(255,255,255,.12);font-size:13px}
.copilot-field input,.copilot-textarea{background:rgba(255,255,255,.04);color:#f5f3ee}
.copilot-field input:focus,.copilot-field select:focus{border-color:rgba(214,178,103,.6)}
.copilot-model-heading{display:flex;align-items:center;gap:8px}
.copilot-model-heading label{margin-right:auto}
.copilot-model-hint{color:#a5aab8;font-size:11px}
.copilot-security-note{font-size:11px;line-height:1.5;color:#9ba0ae;padding:9px 11px;border-radius:8px;background:rgba(214,178,103,.06);border:1px solid rgba(214,178,103,.16)}
.copilot-settings-actions{display:flex;gap:8px;flex-wrap:wrap}
.copilot-btn-primary{background:linear-gradient(135deg,#d6b267,#ebd194);color:#0d0e12;border:none;border-radius:8px;padding:8px 14px;font-size:12.5px;font-weight:700;cursor:pointer}
.copilot-btn-primary:disabled{opacity:.5;cursor:not-allowed}
.copilot-btn-secondary{background:rgba(255,255,255,.05);color:#e6e3da;border:1px solid rgba(255,255,255,.14);border-radius:8px;padding:8px 12px;font-size:12.5px;cursor:pointer}
.copilot-feedback{font-size:12px;padding:8px 10px;border-radius:8px;line-height:1.4}
.copilot-feedback.ok{background:rgba(74,222,128,.1);border:1px solid rgba(74,222,128,.3);color:#9bf2b7}
.copilot-feedback.err{background:rgba(248,113,113,.12);border:1px solid rgba(248,113,113,.32);color:#fca5a5}
.copilot-messages{flex:1;overflow-y:auto;padding:16px 18px;display:flex;flex-direction:column;gap:12px}
.copilot-empty{margin-top:12px;display:flex;flex-direction:column;gap:12px}
.copilot-empty p{font-size:12.5px;line-height:1.55;color:#a5aab8}
.copilot-msg{max-width:92%;padding:10px 12px;border-radius:12px;font-size:13px;line-height:1.55;white-space:pre-wrap;word-break:break-word}
.copilot-msg.user{align-self:flex-end;background:rgba(214,178,103,.16);border:1px solid rgba(214,178,103,.34);color:#faf5e8}
.copilot-msg.assistant{align-self:flex-start;background:rgba(255,255,255,.04);border:1px solid rgba(255,255,255,.08);color:#ebebf0}
.copilot-tools{display:flex;flex-wrap:wrap;gap:5px;margin-bottom:6px}
.copilot-tool-pill{font-family:"Cascadia Code","Consolas",monospace;font-size:10.5px;padding:2px 7px;border-radius:6px;background:rgba(214,178,103,.1);border:1px solid rgba(214,178,103,.25);color:#ebd194}
.copilot-tool-pill.fail{background:rgba(248,113,113,.12);border-color:rgba(248,113,113,.3);color:#fca5a5}
.copilot-composer{padding:12px 16px 14px;border-top:1px solid rgba(255,255,255,.08);display:flex;flex-direction:column;gap:8px}
.copilot-input-row{display:flex;gap:8px;align-items:flex-end}
.copilot-textarea{flex:1;min-height:42px;max-height:120px;resize:vertical;padding:9px 11px;border-radius:10px;border:1px solid rgba(255,255,255,.12);font-family:inherit;font-size:13px;line-height:1.45}
.copilot-textarea:focus{border-color:rgba(214,178,103,.55)}
.copilot-footer-bar{display:flex;justify-content:space-between;align-items:center;font-size:11px;color:#848999}
`

interface ProviderPreset {
  id: string
  label: string
  protocol: 'openai_compatible' | 'anthropic'
  default_base_url: string
  requires_api_key: boolean
  key_placeholder: string
}

interface CopilotConfigResponse {
  provider_id: string
  protocol: string
  base_url: string
  model: string
  temperature: number
  has_api_key: boolean
  api_key_preview: string | null
  requires_api_key: boolean
  storage_backend: string
  key_status_by_provider: Record<string, boolean>
  presets: ProviderPreset[]
}

interface ToolEvent {
  tool: string
  ok: boolean
  summary: string
}

interface ChatMessage {
  role: 'user' | 'assistant'
  content: string
  toolEvents?: ToolEvent[]
}

interface CopilotDrawerProps {
  open: boolean
  width: number
  onWidthChange: (width: number) => void
  onResizingChange: (resizing: boolean) => void
  onClose: () => void
}

async function fetchJson<T>(url: string, init?: RequestInit): Promise<T> {
  const resp = await fetch(url, {
    headers: { 'Content-Type': 'application/json' },
    ...init,
  })
  const data = await resp.json().catch(() => ({}))
  if (!resp.ok) {
    const msg = data?.error?.message || data?.detail || `HTTP ${resp.status}`
    throw new Error(String(msg))
  }
  return data as T
}

export function CopilotDrawer({
  open,
  width,
  onWidthChange,
  onResizingChange,
  onClose,
}: CopilotDrawerProps) {
  const language = useAppStore((state) => state.language)
  const { pathname, search } = useRouterState({ select: (state) => state.location })
  const studyId = pathname === '/factors' && search.studyId
  const zh = language === 'zh-Hant'
  const [dragging, setDragging] = useState(false)

  const [config, setConfig] = useState<CopilotConfigResponse | null>(null)
  const [showSettings, setShowSettings] = useState(false)
  const [providerId, setProviderId] = useState('openai')
  const [baseUrl, setBaseUrl] = useState('')
  const [model, setModel] = useState('')
  const [manualModel, setManualModel] = useState(false)
  const [apiKeyInput, setApiKeyInput] = useState('')
  const [settingsFeedback, setSettingsFeedback] = useState<{ ok: boolean; text: string } | null>(null)
  const [saving, setSaving] = useState(false)
  const [testing, setTesting] = useState(false)

  const [messages, setMessages] = useState<ChatMessage[]>([])
  const [draft, setDraft] = useState('')
  const [sending, setSending] = useState(false)
  const [chatError, setChatError] = useState<string | null>(null)
  const bottomRef = useRef<HTMLDivElement | null>(null)
  const dockRef = useRef<HTMLElement | null>(null)
  const editingModelConnection = useRef(false)
  const activePreset = config?.presets.find((p) => p.id === providerId)
  const providerHasKey = Boolean(config?.key_status_by_provider?.[providerId])
  const requiresKey = Boolean(activePreset?.requires_api_key)
  const { catalog, status: modelStatus, detect } = useCopilotModels({
    enabled: open && Boolean(activePreset),
    providerId, baseUrl, apiKey: apiKeyInput, requiresKey, hasKey: providerHasKey,
    editing: editingModelConnection,
  })

  useEffect(() => {
    let active = true
    fetchJson<CopilotConfigResponse>('/api/app/copilot/config')
      .then((data) => {
        if (!active) return
        setConfig(data)
        setProviderId(data.provider_id)
        setBaseUrl(data.base_url)
        setModel(data.model)
        if (!data.model || (data.requires_api_key && !data.has_api_key)) {
          setShowSettings(true)
        }
      })
      .catch((err: unknown) => {
        if (active) setChatError(err instanceof Error ? err.message : String(err))
      })
    return () => {
      active = false
    }
  }, [])

  useEffect(() => {
    if (catalog?.source === 'live') {
      setModel((current) => selectCopilotModel(current, catalog.models, manualModel))
    }
  }, [catalog, manualModel])

  useEffect(() => {
    if (dockRef.current) dockRef.current.inert = !open
  }, [open])

  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: 'smooth' })
  }, [messages, sending])

  const handleSelectProvider = (nextId: string) => {
    editingModelConnection.current = false
    setProviderId(nextId)
    setApiKeyInput('')
    setSettingsFeedback(null)
    setManualModel(false)
    const preset = config?.presets.find((p) => p.id === nextId)
    if (preset) {
      setBaseUrl(config?.provider_id === nextId ? config.base_url : preset.default_base_url)
      setModel(config?.provider_id === nextId ? config.model : '')
    }
  }

  const handleSaveSettings = async (clearKey = false) => {
    setSaving(true)
    setSettingsFeedback(null)
    try {
      const updated = await fetchJson<CopilotConfigResponse>('/api/app/copilot/config', {
        method: 'PUT',
        body: JSON.stringify({
          provider_id: providerId,
          base_url: baseUrl.trim(),
          model: selectedModel.trim(),
          api_key: !clearKey && apiKeyInput.trim() ? apiKeyInput.trim() : null,
          clear_api_key: clearKey,
        }),
      })
      setConfig(updated)
      editingModelConnection.current = false
      setApiKeyInput('')
      if (!clearKey && !apiKeyInput.trim() && providerHasKey === Boolean(updated.key_status_by_provider[providerId])) {
        detect(true)
      }
      setSettingsFeedback({
        ok: true,
        text: clearKey
          ? zh ? '已清除此供應商的 API Key。' : 'API key cleared for this provider.'
          : zh ? '已安全儲存至本機系統金鑰庫。' : 'Saved securely to local OS key storage.',
      })
    } catch (err: unknown) {
      setSettingsFeedback({ ok: false, text: err instanceof Error ? err.message : String(err) })
    } finally {
      setSaving(false)
    }
  }

  const handleTestConnection = async () => {
    setTesting(true)
    setSettingsFeedback(null)
    try {
      const res = await fetchJson<{ ok: boolean; model: string; reply_preview: string }>(
        '/api/app/copilot/test',
        { method: 'POST', body: '{}' },
      )
      setSettingsFeedback({
        ok: true,
        text: zh
          ? `連線成功（${res.model}）：${res.reply_preview || 'OK'}`
          : `Connected (${res.model}): ${res.reply_preview || 'OK'}`,
      })
    } catch (err: unknown) {
      setSettingsFeedback({ ok: false, text: err instanceof Error ? err.message : String(err) })
    } finally {
      setTesting(false)
      detect(true)
    }
  }

  const sendMessage = async (textOverride?: string) => {
    const content = (textOverride ?? draft).trim()
    if (!content || sending) return
    setChatError(null)
    const nextHistory: ChatMessage[] = [...messages, { role: 'user', content }]
    setMessages(nextHistory)
    setDraft('')
    setSending(true)
    try {
      const res = await fetchJson<{ reply: string; tool_events?: ToolEvent[] }>(
        '/api/app/copilot/chat',
        {
          method: 'POST',
          body: JSON.stringify({
            messages: nextHistory.map((m) => ({ role: m.role, content: m.content })),
            active_route: studyId ? `/factors?studyId=${encodeURIComponent(studyId)}` : pathname,
            language,
          }),
        },
      )
      setMessages((prev) => [
        ...prev,
        { role: 'assistant', content: res.reply, toolEvents: res.tool_events || [] },
      ])
    } catch (err: unknown) {
      setChatError(err instanceof Error ? err.message : String(err))
    } finally {
      setSending(false)
    }
  }

  const quickPrompts = pathname === '/factors'
    ? zh
      ? ['列出已儲存的因子研究', '解讀因子的 IC、ICIR 和特徵重要性', '解釋過度擬合風險和留出集使用紀錄']
      : ['List saved factor studies', 'Explain IC, ICIR and feature importance', 'Explain overfitting risk and the holdout receipt']
    : zh
    ? [
        '列出本機可用的策略設定檔',
        '檢視最新一次回測的真實績效 KPI',
        '帶我去策略組合配置頁（Compositions）',
      ]
    : [
        'List available strategy configs',
        'Summarize KPIs of the latest backtest run',
        'Open the Compositions page',
      ]

  const needsKey = catalog?.requires_key || !canDetectCopilotModels(requiresKey, providerHasKey, apiKeyInput)
  const modelOptions = !needsKey && catalog?.source === 'live' ? catalog.models : []
  const detectedCount = modelOptions.length
  const noModelSelected = zh ? '尚未選擇模型' : 'No model selected'
  let modelHint = ''
  if (needsKey) {
    modelHint = zh ? '請先輸入 API Key 以自動偵測模型' : 'Enter API key to auto-detect models'
  } else if (modelStatus === 'loading') {
    modelHint = zh ? '正在偵測模型…' : 'Detecting models…'
  } else if (activePreset && !detectedCount && (catalog || modelStatus === 'unavailable')) {
    modelHint = providerId === 'ollama'
      ? (zh ? '尚未偵測到 Ollama 模型。可手動輸入模型 ID，或啟動 Ollama 並下載模型。'
        : 'No Ollama models detected. Enter a model ID or start Ollama and pull a model.')
      : (zh ? '沒有可用的模型清單，請手動輸入模型 ID。' : 'No model list available. Enter a model ID.')
  }
  const selectedModel = selectCopilotModel(model, modelOptions, manualModel)

  const startResize = (event: React.MouseEvent<HTMLDivElement>) => {
    event.preventDefault()
    setDragging(true)
    onResizingChange(true)
    const onMove = (moveEvent: MouseEvent) => {
      onWidthChange(window.innerWidth - moveEvent.clientX)
    }
    const onUp = () => {
      setDragging(false)
      onResizingChange(false)
      window.removeEventListener('mousemove', onMove)
      window.removeEventListener('mouseup', onUp)
      window.dispatchEvent(new Event('resize'))
    }
    window.addEventListener('mousemove', onMove)
    window.addEventListener('mouseup', onUp)
  }

  return (
    <aside
      className="copilot-dock"
      id="copilot-panel"
      ref={dockRef}
      style={{ width }}
      aria-label="AI Copilot"
      aria-hidden={!open}
    >
      <style>{COPILOT_STYLES}</style>
      <div
        className={`copilot-resizer ${dragging ? 'dragging' : ''}`}
        onMouseDown={startResize}
        title={zh ? '拖曳調整側欄寬度' : 'Drag to resize Copilot pane'}
      />
      <header className="copilot-header">
          <div className="copilot-title-group">
            <div className="copilot-title-row">
              <span>AI Copilot</span>
              <span className="copilot-badge">BYOK</span>
            </div>
            <div className="copilot-sub">
              {config ? `${config.provider_id} · ${config.model || noModelSelected}` : (zh ? '載入中…' : 'Loading…')}
            </div>
          </div>
          <div className="copilot-header-actions">
            <button
              type="button"
              className={`copilot-icon-btn ${showSettings ? 'active' : ''}`}
              onClick={() => {
                editingModelConnection.current = false
                setShowSettings((v) => !v)
              }}
            >
              {showSettings ? (zh ? '返回對話' : 'Chat') : (zh ? 'API 設定' : 'API Key')}
            </button>
            <button type="button" className="copilot-icon-btn" onClick={onClose} aria-label="Close">
              ✕
            </button>
          </div>
        </header>

        {showSettings ? (
          <div className="copilot-settings">
            <div className="copilot-field">
              <label htmlFor="copilot-provider">
                <span>{zh ? 'AI 模型供應商（2 套通用協議涵蓋全網與本地模型）' : 'Provider (2 universal protocols)'}</span>
              </label>
              <select
                id="copilot-provider"
                value={providerId}
                disabled={saving || testing}
                onChange={(e) => handleSelectProvider(e.target.value)}
              >
                {(config?.presets || []).map((preset) => (
                  <option key={preset.id} value={preset.id}>
                    {preset.label}
                    {config?.key_status_by_provider?.[preset.id] ? ' ✓' : ''}
                  </option>
                ))}
              </select>
            </div>

            <div className="copilot-field">
              <div className="copilot-model-heading">
                <label htmlFor="copilot-model">{zh ? '模型' : 'Model'}</label>
                {detectedCount > 0 && (
                  <span className="copilot-badge">{zh ? `已偵測到 ${detectedCount} 個模型` : `${detectedCount} DETECTED`}</span>
                )}
                <button
                  type="button"
                  className="copilot-icon-btn"
                  title={zh ? '重新偵測模型' : 'Refresh models'}
                  aria-label={zh ? '重新偵測模型' : 'Refresh models'}
                  disabled={!activePreset || needsKey || modelStatus === 'loading'}
                  onClick={() => detect(true)}
                >↻</button>
              </div>
              {manualModel ? (
                <input
                  id="copilot-model"
                  aria-label={zh ? '自訂模型 ID' : 'Custom model ID'}
                  value={model}
                  onChange={(e) => setModel(e.target.value)}
                  placeholder={zh ? '輸入模型 ID' : 'Enter model ID'}
                />
              ) : (
                <select id="copilot-model" className="copilot-model-select" value={needsKey ? '' : selectedModel} onChange={(e) => setModel(e.target.value)}>
                  {!detectedCount && <option value={needsKey ? '' : selectedModel}>
                    {!needsKey && selectedModel ? selectedModel : modelHint || noModelSelected}
                  </option>}
                  {modelOptions.map(({ id, label }) => <option key={id} value={id}>{label}</option>)}
                </select>
              )}
              <div className="copilot-model-heading">
                <span className="copilot-model-hint" role="status">
                  {(manualModel || (!needsKey && selectedModel)) && modelHint}
                </span>
                <button type="button" className="copilot-icon-btn" onClick={() => setManualModel((value) => !value)}>
                  {manualModel ? (zh ? '顯示清單' : 'Show list') : (zh ? '自訂模型 ID' : 'Custom model ID')}
                </button>
              </div>
            </div>

            <div className="copilot-field">
              <label htmlFor="copilot-base-url">
                <span>Base URL</span>
              </label>
              <input
                id="copilot-base-url"
                value={baseUrl}
                disabled={saving || testing}
                onChange={(e) => {
                  editingModelConnection.current = true
                  setBaseUrl(e.target.value)
                }}
                onBlur={() => detect()}
                placeholder={activePreset?.default_base_url || 'https://api.openai.com/v1'}
              />
            </div>

            <div className="copilot-field">
              <label htmlFor="copilot-api-key">
                <span>API Key</span>
                <span style={{ color: providerHasKey ? '#9bf2b7' : '#8b90a0', fontWeight: 500 }}>
                  {providerHasKey
                    ? `${zh ? '已儲存' : 'Saved'}${config?.provider_id === providerId && config.api_key_preview ? ` (${config.api_key_preview})` : ''}`
                    : activePreset?.requires_api_key
                      ? (zh ? '未設定' : 'Not set')
                      : (zh ? '本地免 Key' : 'Optional locally')}
                </span>
              </label>
              <input
                id="copilot-api-key"
                type="password"
                autoComplete="off"
                disabled={saving || testing}
                value={apiKeyInput}
                onChange={(e) => {
                  editingModelConnection.current = true
                  setApiKeyInput(e.target.value)
                }}
                onBlur={() => detect()}
                placeholder={
                  providerHasKey
                    ? (zh ? '留空維持現有 Key，或貼上新 Key 覆蓋' : 'Leave blank to keep existing key')
                    : (activePreset?.key_placeholder || 'sk-...')
                }
              />
            </div>

            <div className="copilot-security-note">
              {zh
                ? `金鑰保護方式：${config?.storage_backend || 'OS Key Storage'}。API Key 只存在你的本機系統金鑰庫，絕不寫入專案資料夾或 Git，且預設直連官方 MCP 工具執行本機回測研究（永不下單）。`
                : `Key storage: ${config?.storage_backend || 'OS Key Storage'}. Keys stay strictly on your local OS keystore, never inside the repo, and only run local historical research tools.`}
            </div>

            <div className="copilot-settings-actions">
              <button
                type="button"
                className="copilot-btn-primary"
                disabled={saving || testing}
                onClick={() => handleSaveSettings(false)}
              >
                {saving ? (zh ? '儲存中…' : 'Saving…') : (zh ? '儲存設定' : 'Save Settings')}
              </button>
              <button
                type="button"
                className="copilot-btn-secondary"
                disabled={saving || testing}
                onClick={handleTestConnection}
              >
                {testing ? (zh ? '測試中…' : 'Testing…') : (zh ? '測試連線' : 'Test Connection')}
              </button>
              {providerHasKey && (
                <button
                  type="button"
                  className="copilot-btn-secondary"
                  disabled={saving || testing}
                  onClick={() => handleSaveSettings(true)}
                >
                  {zh ? '清除 Key' : 'Clear Key'}
                </button>
              )}
            </div>

            {settingsFeedback && (
              <div className={`copilot-feedback ${settingsFeedback.ok ? 'ok' : 'err'}`}>
                {settingsFeedback.text}
              </div>
            )}
          </div>
        ) : (
          <>
            <div className="copilot-messages">
              {messages.length === 0 ? (
                <div className="copilot-empty">
                  <p>
                    {zh
                      ? '直接用自然語言操作 lo2cin4bt：查詢策略設定、靜態驗證 JSON、啟動本機回測、解讀真實 KPI，並自動切換工作台畫面。'
                      : 'Control lo2cin4bt with natural language: inspect configs, validate strategy JSON, launch local backtests, read verified KPIs, and focus workbench views.'}
                  </p>
                  <div className="copilot-chips">
                    {quickPrompts.map((prompt) => (
                      <button
                        key={prompt}
                        type="button"
                        className="copilot-chip"
                        onClick={() => sendMessage(prompt)}
                      >
                        {prompt}
                      </button>
                    ))}
                  </div>
                </div>
              ) : (
                messages.map((msg, idx) => (
                  <div key={idx} className={`copilot-msg ${msg.role}`}>
                    {msg.toolEvents && msg.toolEvents.length > 0 && (
                      <div className="copilot-tools">
                        {msg.toolEvents.map((ev, eIdx) => (
                          <span
                            key={eIdx}
                            className={`copilot-tool-pill ${ev.ok ? '' : 'fail'}`}
                            title={ev.summary}
                          >
                            {ev.ok ? '✓' : '✕'} {ev.tool.replace('lo2cin4bt_', '')}
                          </span>
                        ))}
                      </div>
                    )}
                    <div>{msg.content}</div>
                  </div>
                ))
              )}
              {sending && (
                <div className="copilot-msg assistant">
                  {zh ? '正在思考並調用本機工具…' : 'Thinking & running local tools…'}
                </div>
              )}
              {chatError && <div className="copilot-feedback err">{chatError}</div>}
              <div ref={bottomRef} />
            </div>

            <div className="copilot-composer">
              <div className="copilot-input-row">
                <textarea
                  className="copilot-textarea"
                  value={draft}
                  onChange={(e) => setDraft(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === 'Enter' && !e.shiftKey) {
                      e.preventDefault()
                      void sendMessage()
                    }
                  }}
                  placeholder={zh ? '輸入指令，例如：跑 QQQ 範例回測並顯示結果…' : 'Ask Copilot to validate configs, run backtests, or inspect KPIs…'}
                  rows={2}
                />
                <button
                  type="button"
                  className="copilot-btn-primary"
                  disabled={sending || !draft.trim()}
                  onClick={() => void sendMessage()}
                >
                  {zh ? '送出' : 'Send'}
                </button>
              </div>
              <div className="copilot-footer-bar">
                <span>{zh ? 'Enter 送出 · Shift+Enter 換行' : 'Enter to send · Shift+Enter newline'}</span>
                {messages.length > 0 && (
                  <button
                    type="button"
                    className="copilot-chip"
                    onClick={() => {
                      setMessages([])
                      setChatError(null)
                    }}
                  >
                    {zh ? '清空對話' : 'Clear'}
                  </button>
                )}
              </div>
            </div>
          </>
        )}
      </aside>
  )
}
