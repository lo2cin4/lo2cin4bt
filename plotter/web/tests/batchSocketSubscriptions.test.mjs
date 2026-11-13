import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'
const source = readFileSync(new URL('../src/pages/batchSocketSubscriptions.ts', import.meta.url), 'utf8')
const context = { exports: {} }
vm.runInNewContext(ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.CommonJS } }).outputText, context)
const { subscribeBatchSocket } = context.exports
function fixture() {
  const sockets = [], timers = new Map(); let next = 0, refreshes = 0, active = true
  const subscription = subscribeBatchSocket({
    create: () => { const socket = { close() { this.closed = true } }; sockets.push(socket); return socket },
    refresh: () => { refreshes++ }, shouldReconnect: () => active,
    schedule: (fn) => { const id = ++next; timers.set(id, fn); return id },
    cancel: (id) => timers.delete(id),
  })
  return { sockets, timers, subscription, refreshes: () => refreshes, stop: () => { active = false } }
}
test('reconnect refreshes on open and stale socket cannot disturb replacement', () => {
  const f = fixture(), old = f.sockets[0]
  old.onopen(); old.onmessage(); assert.equal(f.refreshes(), 2)
  old.onclose(); assert.equal(f.timers.size, 1)
  const reconnect = [...f.timers.values()][0]; f.timers.clear(); reconnect()
  const current = f.sockets[1]; current.onopen(); assert.equal(f.refreshes(), 3)
  old.onclose(); assert.equal(f.timers.size, 0)
  current.onmessage(); assert.equal(f.refreshes(), 4)
  f.subscription.dispose(); assert.equal(current.closed, true)
  current.onopen(); assert.equal(f.refreshes(), 4)
})
test('dispose cancels timer and stale callbacks cannot reconnect', () => {
  const f = fixture(), old = f.sockets[0]; old.onclose()
  assert.equal(f.timers.size, 1); f.subscription.dispose(); assert.equal(f.timers.size, 0)
  old.onclose(); assert.equal(f.timers.size, 0); assert.equal(f.sockets.length, 1)
})
test('terminal or untracked subscription does not schedule reconnect', () => {
  const f = fixture(); f.stop(); f.sockets[0].onclose(); assert.equal(f.timers.size, 0)
  f.subscription.dispose()
})
