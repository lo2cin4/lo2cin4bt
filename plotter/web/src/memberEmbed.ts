import { useSyncExternalStore } from 'react'

const query = new URLSearchParams(window.location.search)
export const memberEmbed = query.get('embed') === 'member'
// Set the mode before the first render, including the standalone static viewer.
if (memberEmbed) {
  document.documentElement.dataset.embed = 'member'
  if (window.parent !== window) document.documentElement.dataset.embedFramed = ''
}

const mobileEmbed = memberEmbed ? window.matchMedia('(max-width: 640px)') : null
const readMobileEmbed = () => mobileEmbed?.matches ?? false
function subscribeMobileEmbed(change: () => void) {
  mobileEmbed?.addEventListener('change', change)
  return () => mobileEmbed?.removeEventListener('change', change)
}
export function useMobileMemberEmbed() {
  return useSyncExternalStore(subscribeMobileEmbed, readMobileEmbed)
}

export function observeMemberReportHeight() {
  if (!memberEmbed || window.parent === window) return
  const root = document.getElementById('root')
  if (!root) return
  let lastHeight = 0
  let frame = 0
  const update = () => {
    cancelAnimationFrame(frame)
    frame = requestAnimationFrame(() => {
      const height = Math.ceil(Math.max(root.getBoundingClientRect().height, root.scrollHeight))
      if (height <= 0 || height === lastHeight) return
      lastHeight = height
      window.parent.postMessage({ type: 'lo2cin4bt:resize', height }, window.location.origin)
    })
  }
  const observer = new ResizeObserver(update)
  observer.observe(root)
  update()
  return () => {
    observer.disconnect()
    cancelAnimationFrame(frame)
  }
}

let manifestRoutes: Promise<Record<string, unknown> | null> | undefined

export async function memberReportHasRoute(route: string) {
  if (!memberEmbed) return true
  const report = query.get('report')
  if (!report && !/^#\/(overview|matrix|backtests|wfa)(?:\?|$)/.test(window.location.hash)) return true
  if (!manifestRoutes) {
    const base = new URL(report || './', window.location.href)
    if (base.origin !== window.location.origin || base.username || base.password) return false
    manifestRoutes = fetch(new URL('static-report-manifest.json', base), { redirect: 'error' })
      .then(async response => {
        if (!response.ok) return null
        const manifest = await response.json()
        return manifest.schema_version === 'lo2cin4bt-static-report.v1' ? manifest.routes : null
      })
      .catch(() => null)
  }
  const routes = await manifestRoutes
  const file = routes && Object.prototype.hasOwnProperty.call(routes, route) ? routes[route] : null
  return typeof file === 'string' && /^data\/[a-f0-9]{64}\.json$/.test(file)
}
