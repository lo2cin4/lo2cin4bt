import { lazy, Suspense, useState } from 'react'
import { useIsFetching } from '@tanstack/react-query'
import type { PropsWithChildren } from 'react'

import { Link, useRouterState } from '../routing'

import { useCopy } from '../i18n'
import { useAppStore } from '../store'

const CopilotDrawer = lazy(() =>
  import('./CopilotDrawer').then((module) => ({ default: module.CopilotDrawer })),
)

const NAV_ITEMS = [
  { to: '/', labelKey: 'nav.commandCenter' },
  { to: '/run-center', labelKey: 'nav.runCenter' },
  { to: '/metrics', labelKey: 'nav.metrics' },
  { to: '/wfa', labelKey: 'nav.walkForward', compactLabelKey: 'nav.walkForwardCompact' },
  { to: '/compositions', labelKey: 'nav.compositions', compactLabelKey: 'nav.compositionsCompact' },
] as const

// These query families are driven by scheduled polling, even when first mounted.
const pollingQuery = /^(live-status|composition-batch|selected-replay-batch)$/

function AppLoadingProgress() {
  const fetching = useIsFetching({ predicate: query => !pollingQuery.test(String(query.queryKey[0])) })
  return <div className="app-loading-progress" data-active={fetching > 0} aria-hidden="true" />
}

export function AppShell({ children }: PropsWithChildren) {
  const pathname = useRouterState({ select: (state) => state.location.pathname })
  const language = useAppStore((state) => state.language)
  const setLanguage = useAppStore((state) => state.setLanguage)
  const [copilotOpen, setCopilotOpen] = useState(false)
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

  const handleCopilotWidthChange = (nextWidth: number) => {
    const clamped = Math.max(320, Math.min(640, Math.round(nextWidth)))
    setCopilotWidth(clamped)
    try {
      localStorage.setItem('lo2cin4bt.copilot.width', String(clamped))
    } catch {
      // ignore storage errors
    }
  }

  const toggleCopilot = () => {
    setCopilotOpen((prev) => {
      const next = !prev
      window.setTimeout(() => window.dispatchEvent(new Event('resize')), 200)
      return next
    })
  }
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
          <a href="https://t.me/lo2cin4group" target="_blank" rel="noreferrer">Telegram</a>
          <a href="https://discord.gg/sSnZuq3DNu" target="_blank" rel="noreferrer">Discord</a>
        </div>
      </div>
    </section>
  )

  return (
    <div className="app-shell">
      <AppLoadingProgress />
      <aside className="app-sidebar">
        <div className="brand-wrap">
          <div className="brand-title">lo2cin4bt</div>
        </div>
        <nav className="nav-stack">
          {NAV_ITEMS.map((item) => (
            <Link
              key={item.to}
              to={item.to}
              aria-label={t(item.labelKey)}
              className={`nav-link ${pathname === item.to || pathname.startsWith(`${item.to}/`) ? 'active' : ''}`}
            >
              {'compactLabelKey' in item ? <>
                <span className="nav-label-full">{t(item.labelKey)}</span>
                <span className="nav-label-compact">{t(item.compactLabelKey)}</span>
              </> : t(item.labelKey)}
            </Link>
          ))}
          <button
            type="button"
            className={`nav-link ${copilotOpen ? 'active' : ''}`}
            onClick={toggleCopilot}
            style={{
              marginTop: 6,
              border: '1px solid rgba(214, 178, 103, 0.34)',
              background: copilotOpen ? 'rgba(214, 178, 103, 0.18)' : 'rgba(214, 178, 103, 0.08)',
              color: '#f3dba2',
              textAlign: 'left',
              cursor: 'pointer',
            }}
          >
            ✦ AI Copilot
          </button>
        </nav>
        <div className="sidebar-bottom">
          <div className="sidebar-promotion">{promotion}</div>
          <div className="language-toggle" aria-label="Language">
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
          </div>
        </div>
      </aside>
      <main
        className="app-main"
        style={
          copilotOpen
            ? {
                marginRight: copilotWidth,
                transition: copilotResizing ? 'none' : 'margin-right 0.18s ease',
              }
            : { transition: 'margin-right 0.18s ease' }
        }
      >
        {children}
      </main>
      <footer className="mobile-promotion">{promotion}</footer>
      {copilotOpen && (
        <Suspense fallback={null}>
          <CopilotDrawer
            open={copilotOpen}
            width={copilotWidth}
            onWidthChange={handleCopilotWidthChange}
            onResizingChange={setCopilotResizing}
            onClose={() => {
              setCopilotOpen(false)
              window.setTimeout(() => window.dispatchEvent(new Event('resize')), 200)
            }}
          />
        </Suspense>
      )}
    </div>
  )
}
