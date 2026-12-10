import { useCallback, useEffect, useRef, useState } from 'react'

import { api, type CopilotModelsResponse } from '../api'

export function canDetectCopilotModels(providerId: string, hasKey: boolean, key: string, manual = false) {
  const length = key.trim().length
  return length > 0 ? length >= 8 : hasKey || providerId === 'ollama' || manual
}

export function useCopilotModels({
  enabled, providerId, baseUrl, apiKey, hasKey, editing,
}: {
  enabled: boolean
  providerId: string
  baseUrl: string
  apiKey: string
  hasKey: boolean
  editing: { current: boolean }
}) {
  const [catalog, setCatalog] = useState<CopilotModelsResponse | null>(null)
  const [status, setStatus] = useState<'idle' | 'loading' | 'unavailable'>('idle')
  const request = useRef<AbortController | null>(null)
  const timer = useRef<number>()
  const detect = useCallback((force = false) => {
    editing.current = false
    if (!enabled || !canDetectCopilotModels(providerId, hasKey, apiKey, force)) return
    if (request.current && !force) return
    window.clearTimeout(timer.current)
    request.current?.abort()
    const controller = new AbortController()
    request.current = controller
    setStatus('loading')
    api.copilotModels({
      provider_id: providerId,
      base_url: baseUrl.trim() || undefined,
      api_key: apiKey.trim() || undefined,
    }, controller.signal).then((result) => {
      if (controller.signal.aborted) return
      setCatalog(result)
      setStatus('idle')
    }).catch(() => {
      if (controller.signal.aborted) return
      setCatalog(null)
      setStatus('unavailable')
    })
  }, [enabled, providerId, baseUrl, apiKey, hasKey, editing])

  useEffect(() => {
    setCatalog(null)
    setStatus('idle')
    if (enabled) {
      if (editing.current) timer.current = window.setTimeout(() => detect(), 600)
      else detect()
    }
    return () => {
      window.clearTimeout(timer.current)
      request.current?.abort()
      request.current = null
    }
  }, [detect, editing, enabled])

  return { catalog: catalog?.provider_id === providerId ? catalog : null, status, detect }
}
