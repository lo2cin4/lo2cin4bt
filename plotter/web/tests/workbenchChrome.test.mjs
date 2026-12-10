import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'

const read = (path) => readFileSync(new URL(`../src/${path}`, import.meta.url), 'utf8')

test('native select popups use dark text on light backgrounds', () => {
  const css = read('styles.css')
  assert.match(css, /select option,\s*select optgroup\s*\{\s*color:\s*#111111;\s*background-color:\s*#ffffff;/)
  assert.match(css, /select option:is\(:checked, :hover\)\s*\{\s*color:\s*#111111;/)
})

test('the titlebar owns both panel toggles, navigation and app actions', () => {
  const shell = read('components/AppShell.tsx')
  const chrome = read('components/WorkbenchChrome.tsx')
  assert.match(shell, /<WorkbenchChrome[\s\S]*?toggleLeft=\{toggleSidebar\} toggleRight=\{toggleCopilot\}/)
  assert.match(shell, /localStorage\.setItem\(LEFT_SIDEBAR_KEY, String\(sidebarOpen\)\)/)
  assert.doesNotMatch(shell, /AI Copilot/)
  assert.match(chrome, /aria-pressed=\{leftOpen\} onClick=\{toggleLeft\}/)
  assert.match(chrome, /aria-pressed=\{rightOpen\} onClick=\{toggleRight\}/)
  for (const action of ["openFolder('configs')", "openFolder('outputs')", 'location.reload()',
    "setLanguage(zh ? 'en' : 'zh-Hant')", 'Pure Rust Core', 'navigate(-1)', 'navigate(1)']) {
    assert.ok(chrome.includes(action), action)
  }
  assert.match(chrome, /\{invoke && \(/)
})

test('Ctrl+B and Ctrl+L toggle panels outside editing controls', () => {
  const shell = read('components/AppShell.tsx')
  assert.match(shell, /!event\.ctrlKey/)
  assert.match(shell, /closest\('input,textarea,select,\[contenteditable\]'\)/)
  assert.match(shell, /if \(key !== 'b' && key !== 'l'\) return\s+event\.preventDefault\(\)/)
  assert.match(shell, /if \(key === 'b'\) toggleSidebar\(\)\s+else toggleCopilot\(\)/)
})
