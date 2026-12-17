import assert from 'node:assert/strict'
import { readFileSync, readdirSync } from 'node:fs'
import { test } from 'node:test'
import vm from 'node:vm'
import postcss from 'postcss'
import React from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import ts from 'typescript'

const read = path => readFileSync(new URL(path, import.meta.url), 'utf8')
const source = path => read('../src/' + path)
const noop = () => {}
const passthrough = ({ children }) => children
const useState = initial => [typeof initial === 'function' ? initial() : initial, noop]

function load(path, dependencies = {}, globals = {}) {
  const exports = {}
  const { outputText } = ts.transpileModule(source(path), {
    compilerOptions: { jsx: ts.JsxEmit.React, module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2020 },
  })
  vm.runInNewContext(outputText, { exports, React, require: name => dependencies[name] ?? {}, ...globals })
  return exports
}

const copy = load('i18n.ts')
const css = postcss.parse(source('styles.css'))
function declarations(selector) {
  const result = {}
  css.walkRules(rule => {
    if (rule.selectors.includes(selector)) {
      rule.walkDecls(({ prop, value }) => { result[prop] = value })
    }
  })
  return result
}

test('native selects, Copilot models and date inputs share the dark theme', () => {
  assert.equal(declarations(':root')['color-scheme'], 'dark')
  for (const selector of ['select', 'select option', 'select optgroup', '.copilot-field select.copilot-model-select', 'input[type=date]', 'input[type=datetime-local]']) {
    const rule = declarations(selector)
    assert.deepEqual([rule.color, rule['background-color']], ['#f5f3ee', '#14171d'], selector)
  }
  const active = declarations('select option:is(:checked, :hover, :active)')
  assert.deepEqual([active.color, active['background-color']], ['var(--gold-soft)', '#262118'])
  assert.equal(declarations('select:not([size], [multiple])').appearance, 'base-select')
  assert.equal(declarations('::picker(select)').background, '#14171d')
  const selectedRow = declarations('select[size] option:checked')
  assert.match(selectedRow['box-shadow'], /inset .*#262118/)
  assert.equal(selectedRow['-webkit-text-fill-color'], active.color)
  css.walkDecls(/^(background(-color)?|color-scheme)$/, ({ parent, value }) => {
    if (/(^|[\s,(>])(select|option|optgroup)\b/.test(parent.selector)) {
      assert.doesNotMatch(value, /#(?:fff){1,2}\b|\blight\b/i, parent.selector)
    }
  })
})

test('global scrollbars pair a dark track with a gold thumb', () => {
  const all = declarations('*')
  assert.equal(all['scrollbar-width'], 'thin')
  assert.equal(all['scrollbar-color'], '#e8b97d80 #0c0e12')
  assert.ok(declarations('::-webkit-scrollbar').width)
  for (const part of ['track', 'corner']) assert.equal(declarations('::-webkit-scrollbar-' + part).background, '#0c0e12')
  assert.equal(declarations('::-webkit-scrollbar-thumb').background, '#e8b97d80')
  assert.equal(declarations('::-webkit-scrollbar-thumb:hover').background, 'var(--gold)')
})

test('form accents and keyboard focus use the global gold token', () => {
  assert.equal(declarations(':root')['accent-color'], 'var(--gold)')
  assert.equal(declarations(':focus-visible').outline, '2px solid var(--gold)')
  css.walkDecls('outline', ({ parent, value }) => {
    if (parent.selector.includes(':focus-visible')) assert.match(value, /var\(--gold\)/, parent.selector)
  })
  assert.doesNotMatch(source('components/CopilotDrawer.tsx'), /outline:\s*none/)
})

test('composition rows keep the label flush left when the disclosure is a button', () => {
  const picker = source('pages/CompositionSourcePicker.tsx')
  assert.match(picker, /<div className="composition-library-name"[^\n]*<strong>\{row.label\}/)
  assert.match(picker, /<button[^\n]+composition-library-name[\s\S]*?<strong>\{row.label\}[\s\S]*?<span aria-hidden="true">\{expanded/)
  const row = declarations('.composition-library button.composition-library-name')
  assert.deepEqual([row.display, row.width, row['justify-content'], row['text-align'], row['align-items'], row.padding, row.border],
    ['flex', '100%', 'flex-start', 'left', 'flex-start', '0', '0'])
})

test('the sidebar identifies the lifetime membership and both free groups in each language', () => {
  let language = 'en'
  const { AppShell } = load('components/AppShell.tsx', {
    react: { lazy: React.lazy, Suspense: React.Suspense, useCallback: fn => fn, useEffect: noop, useLayoutEffect: noop, useRef: () => ({}), useState },
    '@tanstack/react-query': { useIsFetching: () => 0, useQuery: () => ({}) },
    '../api': { api: {} },
    '../routing': { Link: passthrough, useRouterState: () => '/' },
    '../memberEmbed': { memberEmbed: true },
    '../store': { useAppStore: select => select({ language }) },
    '../i18n': copy,
  })
  const render = () => renderToStaticMarkup(AppShell({}))
  assert.match(render(), />Explore Lifetime Membership<.*>Free Community Groups</)
  assert.match(render(), /aria-label="Telegram \(Free\)".*aria-label="Discord \(Free\)"/)
  language = 'zh-Hant'
  assert.match(render(), />探索終身會籍<.*>免費社群群組</)
  assert.match(render(), /aria-label="免費加入 Telegram 群組".*aria-label="免費加入 Discord 群組"/)
  assert.equal(declarations('.sidebar-promotion :is(.sidebar-cta-kicker,.sidebar-cta-copy,.sidebar-cta-community-title)').display, undefined)
})

function sidebarActivity(batches, language = 'zh-Hant') {
  const { AppShell } = load('components/AppShell.tsx', {
    react: { lazy: React.lazy, Suspense: () => null, useCallback: fn => fn, useEffect: noop, useLayoutEffect: noop, useRef: () => ({}), useState },
    '@tanstack/react-query': {
      useIsFetching: () => 0,
      useQuery: ({ select }) => ({ data: select({ active_batches: batches, resource_snapshot: { active_batch_count: batches.length } }) }),
    },
    '../api': { api: {} },
    '../routing': { Link: ({ to, children }) => React.createElement('a', { href: to }, children), useRouterState: () => '/metrics' },
    '../store': { useAppStore: select => select({ language }) },
    '../i18n': copy,
  })
  const html = renderToStaticMarkup(AppShell({}))
  const links = [...html.matchAll(/<a href="([^"]+)">(.*?)<\/a>/g)]
  return { html, running: links.filter(([, , content]) => content.includes('nav-spinner')).map(([, to]) => to) }
}

const runningBatch = module => ({ module, status: 'running' })

test('only Run Center spins for backtests, WFA, matrices, replays and other general jobs', () => {
  for (const module of ['autorunner', 'wfa', 'mixed', 'parameter_matrix', 'selected_replay', 'other']) {
    const { html, running } = sidebarActivity([runningBatch(module), { module: 'composition', status: 'queued' }])
    assert.deepEqual(running, ['/run-center'], module)
    assert.match(html, /href="\/run-center">執行中心<span class="nav-spinner" role="status" aria-label="執行中"/)
  }
})

test('only Strategy Allocation spins for a composition or its saved analysis', () => {
  for (const module of ['composition', 'composition_analysis']) {
    const { html, running } = sidebarActivity([runningBatch(module), { module: 'wfa', status: 'queued' }], 'en')
    assert.deepEqual(running, ['/compositions'], module)
    assert.match(html, /class="nav-spinner" role="status" aria-label="Running"/)
  }
})

test('each running page gets one ring and idle navigation has none', () => {
  const { html, running } = sidebarActivity(['wfa', 'composition', 'autorunner'].map(runningBatch))
  assert.deepEqual(running, ['/run-center', '/compositions'])
  assert.equal(html.match(/nav-spinner/g).length, 2)
  assert.doesNotMatch(sidebarActivity([]).html, /nav-spinner/)
  assert.doesNotMatch(sidebarActivity([{ module: 'composition', status: 'queued' }]).html, /nav-spinner/)
  const ring = declarations('.nav-spinner')
  assert.deepEqual([ring.width, ring.height, ring['border-top-color']], ['14px', '14px', 'var(--gold-soft)'])
})

test('both factor module names share one running indicator and a bilingual route', () => {
  for (const module of ['factor_research', 'ml_alpha']) {
    const { html, running } = sidebarActivity([runningBatch(module)], 'en')
    assert.deepEqual(running, ['/factors'])
    assert.match(html, /Factor &amp; ML Research/)
    assert.match(sidebarActivity([runningBatch(module)]).html, /因子與 ML 研究/)
  }
  assert.deepEqual(sidebarActivity(['factor_research', 'ml_alpha'].map(runningBatch)).running, ['/factors'])
  assert.deepEqual(sidebarActivity([{ module: 'factor_research', status: 'queued' }]).running, [])
})

test('a pathname change resets main and document scroll before paint without resetting query changes', () => {
  let location = { pathname: '/metrics', search: { runId: 'first' } }
  let previous
  const main = { scrollTop: 0 }
  const scrolls = []
  const { AppShell } = load('components/AppShell.tsx', {
    react: {
      lazy: React.lazy, Suspense: React.Suspense, useCallback: fn => fn, useEffect: noop, useRef: () => ({ current: main }), useState,
      useLayoutEffect: (effect, deps) => {
        if (!previous || deps.some((value, index) => value !== previous[index])) effect()
        previous = deps
      },
    },
    '@tanstack/react-query': { useQuery: () => ({}) },
    '../api': { api: {} },
    '../routing': { Link: passthrough, useRouterState: ({ select }) => select({ location }) },
    '../store': { useAppStore: select => select({ language: 'en' }) },
    '../i18n': copy,
  }, { window: { scrollTo: options => scrolls.push({ ...options }) } })
  AppShell({})
  main.scrollTop = 420
  location = { ...location, search: { runId: 'second' } }
  AppShell({})
  assert.equal(main.scrollTop, 420)
  assert.equal(scrolls.length, 1)
  location = { pathname: '/wfa', search: {} }
  AppShell({})
  assert.equal(main.scrollTop, 0)
  assert.deepEqual(scrolls, Array(2).fill({ top: 0, left: 0, behavior: 'instant' }))
})

test('Quick Start shows only running and completed with the first successful run creation date', () => {
  let language = 'en'
  let runs = [
    { run_id: 'later', created_at: '2026-12-08T00:00:00+08:00', completed_at: '2026-12-08T01:00:00+08:00' },
    { run_id: 'earlier', created_at: '2026-11-29T00:00:00+08:00', completed_at: '2026-12-09T01:00:00+08:00' },
  ]
  const { CommandCenterPage } = load('pages/CommandCenterPage.tsx', {
    react: { useMemo: fn => fn(), useEffect: noop, useRef: () => ({}), useState },
    '@tanstack/react-query': {
      useQueryClient: () => ({}),
      useQuery: ({ queryKey }) => ({ data: queryKey[0] === 'live-status'
        ? { resource_snapshot: { active_batch_count: 1, cpu_count: 8, scheduler_capacity: 1 } }
        : { successful_runs: runs, resource_snapshot: { successful_runs: 2, failed_runs: 4 } } }),
    },
    '../api': { api: {} },
    '../routing': { Link: passthrough },
    '../components/StatusBadge': { StatusBadge: () => null },
    '../store': { useAppStore: select => select({ language }) },
    '../i18n': copy,
    '../uiVocabulary': { moduleLabel: value => value },
    './commandCenterPagination': {
      COMMAND_CENTER_PAGE_SIZES: [10],
      paginateRows: () => ({ pageRows: [], totalPages: 1 }),
      pageNavigationItems: () => [],
    },
  })
  const renderCard = () => renderToStaticMarkup(CommandCenterPage()).match(/<section[^>]+aria-label="[^"]+"[^>]*>.*?<\/section>/)[0]
  const english = renderCard()
  assert.match(english, /<dt>Running<\/dt><dd>1<\/dd>.*<dt>Completed<\/dt><dd>2<\/dd>/)
  assert.doesNotMatch(english, /Failed|CPU|Capacity|Workflow breakdown/)
  assert.match(english, /dateTime="2026-11-29">Since 2026-11-29</i)
  language = 'zh-Hant'
  assert.match(renderCard(), />自 2026-11-29 起</)
  runs = []
  assert.doesNotMatch(renderCard(), /<time|cc-since/)
})

test('zh-Hant translates every bundled strategy and WFA note without rewriting source or custom notes', () => {
  const { localizeExampleNote } = load('i18n/exampleNotes.ts')
  const directory = new URL('../../../backtester/contracts/strategy/examples/', import.meta.url)
  const examples = readdirSync(directory, { recursive: true }).filter(name => name.endsWith('.json'))
    .map(name => JSON.parse(readFileSync(new URL(name.replaceAll('\\', '/'), directory), 'utf8')))
  for (const schema of ['strategy_run', 'wfa_run']) {
    assert.ok(examples.some(example => example.schema_version === schema), schema)
  }
  const notes = new Set(examples.flatMap(example => example.metadata?.notes ?? []))
  assert.ok(notes.size >= 76)
  const sentences = new Intl.Segmenter('en', { granularity: 'sentence' })
  for (const note of notes) {
    const translation = localizeExampleNote(note, 'zh-Hant')
    assert.notEqual(translation, note, note)
    assert.match(translation, /\p{Script=Han}/u, note)
    for (const { segment } of sentences.segment(note)) {
      assert.ok(!translation.includes(segment.trim()), segment)
    }
    assert.equal(localizeExampleNote(note, 'en'), note)
  }
  assert.equal(localizeExampleNote('My own research notes.', 'zh-Hant'), 'My own research notes.')
  assert.match(source('pages/RunCenterPage.tsx'), /single.catalog_kind === 'builtin' \? localizeExampleNote\(note, language\) : note/)
})

test('strategy table centers controls, right-aligns metrics and caps names with hover labels', () => {
  for (const cell of ['th', 'td']) assert.equal(declarations('.data-table ' + cell)['vertical-align'], 'middle')
  assert.equal(declarations('.table-sort-button').display, 'inline-flex')
  assert.equal(declarations('.table-sort-button')['align-items'], 'center')
  assert.equal(declarations('.strategy-results :is(th,td):nth-child(-n+3)')['text-align'], 'center')
  assert.equal(declarations('.strategy-results :is(th,td):nth-child(n+5):not(:last-child)')['text-align'], 'right')
  assert.equal(declarations('.data-table :is(.action-column-header,.action-column-cell)')['text-align'], 'center')
  assert.equal(declarations('.craft-name')['max-width'], '200px')
  assert.equal(declarations('.craft-name span')['text-overflow'], 'ellipsis')
  const page = source('pages/MetricsOverviewPage.tsx')
  assert.match(page, /title=\{mosaic \? undefined : label\}/)
  const list = page.slice(page.indexOf('captureId="strategy_list"'), page.indexOf('className="data-table strategy-results overview-strategy-table"'))
  assert.doesNotMatch(list, /label=\{[^\n]*'Trade quality'/)
})

test('one-click screenshot failures show the API detail in a visible alert', async () => {
  class AppApiError extends Error {
    detail = 'Could not launch a browser for screenshot capture.'
  }
  let position = 0
  const state = []
  const { ShareToolbar } = load('components/ShareToolbar.tsx', {
    react: { useState: initial => {
      const index = position++
      return [state[index] ?? initial, value => { state[index] = value }]
    } },
    '../api': { AppApiError, api: { captureScreenshotBundle: async () => { throw new AppApiError() } } },
    '../store': { useAppStore: select => select({ language: 'en', selectedMetricsRunId: 'run', selectedBacktestId: 'candidate' }) },
  })
  const toolbar = ShareToolbar()
  const submit = toolbar.props.children.find(button => button?.props.children === 'Download all')
  await submit.props.onClick()
  position = 0
  const html = renderToStaticMarkup(ShareToolbar())
  assert.match(html, /role="alert">Could not launch a browser for screenshot capture\.<\/p>/)
})
