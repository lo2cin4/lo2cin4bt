import { lazy, Suspense, useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react'
import { useIsFetching, useQuery } from '@tanstack/react-query'
import type { CSSProperties, PropsWithChildren } from 'react'

import { Link, useRouterState } from '../routing'

import { api } from '../api'
import { useCopy } from '../i18n'
import { memberEmbed } from '../memberEmbed'
import { useAppStore } from '../store'

const CopilotDrawer = lazy(() =>
  import('./CopilotDrawer').then((module) => ({ default: module.CopilotDrawer })),
)
const WorkbenchChrome = lazy(() =>
  import('./WorkbenchChrome').then((module) => ({ default: module.WorkbenchChrome })),
)

const NAV_ITEMS = [
  { to: '/', labelKey: 'nav.commandCenter' },
  { to: '/run-center', labelKey: 'nav.runCenter' },
  { to: '/metrics', labelKey: 'nav.metrics' },
  { to: '/wfa', labelKey: 'nav.walkForward', compactLabelKey: 'nav.walkForwardCompact' },
  { to: '/compositions', labelKey: 'nav.compositions', compactLabelKey: 'nav.compositionsCompact', modules: ['composition', 'composition_analysis'] },
  { to: '/factors', labelKey: 'nav.factorResearch', compactLabelKey: 'nav.factorResearchCompact', modules: ['factor_research', 'ml_alpha'] },
] as const

// The scheduler also lists queued batches. Run Center owns modules without a dedicated page.
function runningNavItems({ active_batches }: { active_batches: { module: string; status: string }[] }) {
  return active_batches?.filter(batch => batch.status === 'running').map(({ module }) =>
    NAV_ITEMS.find(item => 'modules' in item && item.modules.some(name => name === module))?.to ?? '/run-center')
}

// These query families are driven by scheduled polling, even when first mounted.
const pollingQuery = /^(live-status|composition-batch|factor-batch|selected-replay-batch)$/
const LEFT_SIDEBAR_KEY = 'lo2cin4bt.sidebar.open'

function AppLoadingProgress() {
  const fetching = useIsFetching({ predicate: query => !pollingQuery.test(String(query.queryKey[0])) })
  return <div className="app-loading-progress" data-active={fetching > 0} aria-hidden="true" />
}

export function AppShell({ children }: PropsWithChildren) {
  const pathname = useRouterState({ select: (state) => state.location.pathname })
  const mainRef = useRef<HTMLElement>(null)
  const language = useAppStore((state) => state.language)
  const setLanguage = useAppStore((state) => state.setLanguage)
  const [copilotOpen, setCopilotOpen] = useState(false)
  const [copilotMounted, setCopilotMounted] = useState(false)
  const [sidebarOpen, setSidebarOpen] = useState(() => {
    try {
      return localStorage.getItem(LEFT_SIDEBAR_KEY) !== 'false'
    } catch {
      return true
    }
  })
  const [copilotWidth, setCopilotWidth] = useState(() => {
    try {
      const saved = Number(localStorage.getItem('lo2cin4bt.copilot.width'))
      return Number.isFinite(saved) && saved >= 320 && saved <= 640 ? saved : 400
    } catch {
      return 400
    }
  })
  const [copilotResizing, setCopilotResizing] = useState(false)
  const t = useCopy(language)
  const showActivity = sidebarOpen && !memberEmbed
  const { data: running } = useQuery({
    queryKey: ['live-status'],
    queryFn: api.liveStatus,
    // Command Center and Run Center already refresh this cache entry.
    enabled: showActivity && pathname !== '/' && pathname !== '/run-center',
    staleTime: 1000,
    refetchInterval: 2000,
    select: runningNavItems,
  })

  const handleCopilotWidthChange = (nextWidth: number) => {
    const clamped = Math.max(320, Math.min(640, Math.round(nextWidth)))
    setCopilotWidth(clamped)
    try {
      localStorage.setItem('lo2cin4bt.copilot.width', String(clamped))
    } catch {
      // ignore storage errors
    }
  }

  const toggleSidebar = useCallback(() => setSidebarOpen((open) => !open), [])
  const toggleCopilot = useCallback(() => {
    setCopilotMounted(true)
    setCopilotOpen((open) => !open)
  }, [])

  useLayoutEffect(() => {
    if (mainRef.current) mainRef.current.scrollTop = 0
    window.scrollTo({ top: 0, left: 0, behavior: 'instant' })
  }, [pathname])

  useEffect(() => {
    const previous = window.history.scrollRestoration
    window.history.scrollRestoration = 'manual'
    return () => { window.history.scrollRestoration = previous }
  }, [])

  useEffect(() => {
    if (memberEmbed) return
    try {
      localStorage.setItem(LEFT_SIDEBAR_KEY, String(sidebarOpen))
    } catch {
      // Storage may be disabled.
    }
  }, [sidebarOpen])

  useEffect(() => {
    if (memberEmbed) return
    const shortcut = (event: KeyboardEvent) => {
      if (!event.ctrlKey || event.altKey || event.metaKey || event.shiftKey || event.repeat ||
          event.defaultPrevented || event.isComposing ||
          (event.target instanceof Element && event.target.closest('input,textarea,select,[contenteditable]'))) return
      const key = event.key.toLowerCase()
      if (key !== 'b' && key !== 'l') return
      event.preventDefault()
      if (key === 'b') toggleSidebar()
      else toggleCopilot()
    }
    window.addEventListener('keydown', shortcut)
    return () => window.removeEventListener('keydown', shortcut)
  }, [toggleSidebar, toggleCopilot])

  useEffect(() => {
    const timer = window.setTimeout(() => window.dispatchEvent(new Event('resize')), 200)
    return () => window.clearTimeout(timer)
  }, [sidebarOpen, copilotOpen, copilotResizing])

  const showSidebar = memberEmbed || sidebarOpen
  const currentView = NAV_ITEMS.find((item) => pathname === item.to || pathname.startsWith(`${item.to}/`))
  const viewTitle = pathname === '/metrics/backtests' ? 'workflow.backtests'
    : pathname === '/metrics/parameter-matrix' ? 'workflow.parameterMatrix'
      : currentView?.labelKey ?? 'nav.commandCenter'
  const promotion = (
    <section className="sidebar-cta" aria-label={t('sidebarCta.label')}>
      <p className="sidebar-cta-kicker">{t('sidebarCta.question')}</p>
      <p className="sidebar-cta-copy">{t('sidebarCta.copy')}</p>
      <a
        className="sidebar-cta-primary"
        href="https://lo2cin4.com/course"
        target="_blank"
        rel="noreferrer"
      >
        {t('sidebarCta.membership')}
      </a>
      <div className="sidebar-cta-community">
        <div className="sidebar-cta-community-title">{t('sidebarCta.community')}</div>
        <div className="sidebar-cta-community-buttons">
          <a href="https://t.me/lo2cin4group" target="_blank" rel="noreferrer"
            aria-label={t('sidebarCta.telegram')} title={t('sidebarCta.telegram')}>Telegram</a>
          <a href="https://discord.gg/sSnZuq3DNu" target="_blank" rel="noreferrer"
            aria-label={t('sidebarCta.discord')} title={t('sidebarCta.discord')}>Discord</a>
        </div>
      </div>
    </section>
  )

  return (
    <div className="app-shell" data-chrome={!memberEmbed} data-left-open={showSidebar} data-resizing={copilotResizing}
      style={{ '--copilot-width': copilotOpen ? `${copilotWidth}px` : '0px' } as CSSProperties}>
      {!memberEmbed && (
        <Suspense fallback={null}>
          <WorkbenchChrome viewTitle={t(viewTitle)}
            leftOpen={showSidebar} rightOpen={copilotOpen} toggleLeft={toggleSidebar} toggleRight={toggleCopilot} />
        </Suspense>
      )}
      <AppLoadingProgress />
      <aside className="app-sidebar" id="workbench-sidebar" aria-hidden={!showSidebar}>
        <nav className="nav-stack">
          {NAV_ITEMS.map((item) => (
            <Link
              key={item.to}
              to={item.to}
              aria-label={t(item.labelKey)}
              tabIndex={showSidebar ? undefined : -1}
              className={`nav-link ${pathname === item.to || pathname.startsWith(`${item.to}/`) ? 'active' : ''}`}
            >
              {'compactLabelKey' in item ? <>
                <span className="nav-label-full">{t(item.labelKey)}</span>
                <span className="nav-label-compact">{t(item.compactLabelKey)}</span>
              </> : t(item.labelKey)}
              {showActivity && running?.includes(item.to) &&
                <span className="nav-spinner" role="status" aria-label={t('commandCenter.running')} />}
            </Link>
          ))}
        </nav>
        <div className="sidebar-bottom">
          <div className="sidebar-promotion">{promotion}</div>
          {memberEmbed && <div className="language-toggle" aria-label="Language">
            <button
              className={`language-toggle-button ${language === 'en' ? 'active' : ''}`}
              onClick={() => setLanguage('en')}
              type="button"
            >
              {t('language.en')}
            </button>
            <button
              className={`language-toggle-button ${language === 'zh-Hant' ? 'active' : ''}`}
              onClick={() => setLanguage('zh-Hant')}
              type="button"
            >
              {t('language.zhHant')}
            </button>
          </div>}
        </div>
      </aside>
      <main className="app-main" ref={mainRef}>
        {children}
      </main>
      <footer className="mobile-promotion">{promotion}</footer>
      {copilotMounted && (
        <Suspense fallback={null}>
          <CopilotDrawer
            open={copilotOpen}
            width={copilotWidth}
            onWidthChange={handleCopilotWidthChange}
            onResizingChange={setCopilotResizing}
            onClose={() => setCopilotOpen(false)}
          />
        </Suspense>
      )}
    </div>
  )
}
