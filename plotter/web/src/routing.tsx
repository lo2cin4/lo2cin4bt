import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useState,
} from 'react'
import type {
  AnchorHTMLAttributes,
  MouseEvent,
  PropsWithChildren,
} from 'react'
import { memberEmbed, observeMemberReportHeight } from './memberEmbed'

type SearchValue = string | number | boolean | null | undefined
type SearchRecord = Record<string, SearchValue>

type RouterState = {
  location: {
    pathname: string
    search: Record<string, string | undefined>
  }
}

type NavigateOptions = {
  to: string
  search?: SearchRecord
  replace?: boolean
}

type LinkProps = Omit<AnchorHTMLAttributes<HTMLAnchorElement>, 'href'> & {
  to: string
  search?: SearchRecord
  activeOptions?: unknown
}

type RouterContextValue = {
  state: RouterState
  navigate: (options: NavigateOptions | number) => void
}

const RouterContext = createContext<RouterContextValue | null>(null)

function searchToQuery(search?: SearchRecord) {
  if (memberEmbed) search = { ...search, embed: 'member' }
  if (!search) return ''
  const params = new URLSearchParams()
  Object.entries(search).forEach(([key, value]) => {
    if (value === undefined || value === null || value === '') return
    params.set(key, String(value))
  })
  const query = params.toString()
  return query ? `?${query}` : ''
}

function buildPath(to: string, search?: SearchRecord) {
  return `${to || '/'}${searchToQuery(search)}`
}

function readRouterState(): RouterState {
  const runCenterDeepLink = window.location.pathname === '/' && window.location.hash === '#/run-center'
  return {
    location: {
      pathname: runCenterDeepLink ? '/run-center' : window.location.pathname || '/',
      search: Object.fromEntries(new URLSearchParams(window.location.search).entries()),
    },
  }
}

function useRouterContext() {
  const context = useContext(RouterContext)
  if (!context) {
    throw new Error('Router hooks must be used inside BrowserRouter')
  }
  return context
}

export function BrowserRouter({ children }: PropsWithChildren) {
  const [state, setState] = useState<RouterState>(readRouterState)
  useEffect(observeMemberReportHeight, [])

  useEffect(() => {
    const syncLocation = () => setState(readRouterState())
    window.addEventListener('popstate', syncLocation)
    return () => window.removeEventListener('popstate', syncLocation)
  }, [])

  const navigate = useCallback((options: NavigateOptions | number) => {
    if (typeof options === 'number') {
      window.history.go(options)
      return
    }
    const { to, search, replace } = options
    const nextPath = buildPath(to, search)
    if (replace) {
      window.history.replaceState(null, '', nextPath)
    } else {
      window.history.pushState(null, '', nextPath)
    }
    setState(readRouterState())
  }, [])

  const value = useMemo<RouterContextValue>(
    () => ({
      state,
      navigate,
    }),
    [state, navigate],
  )

  return <RouterContext.Provider value={value}>{children}</RouterContext.Provider>
}

export function useNavigate() {
  return useRouterContext().navigate
}

export function useRouterState<T>({ select }: { select: (state: RouterState) => T }) {
  return select(useRouterContext().state)
}

export function Link({
  to,
  search,
  activeOptions: _activeOptions,
  onClick,
  target,
  ...props
}: LinkProps) {
  const navigate = useNavigate()
  const href = buildPath(to, search)

  const handleClick = (event: MouseEvent<HTMLAnchorElement>) => {
    onClick?.(event)
    if (
      event.defaultPrevented
      || event.button !== 0
      || event.metaKey
      || event.ctrlKey
      || event.shiftKey
      || event.altKey
      || (target && target !== '_self')
    ) {
      return
    }
    event.preventDefault()
    navigate({ to, search })
  }

  return <a {...props} href={href} onClick={handleClick} target={target} />
}
