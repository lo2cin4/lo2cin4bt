import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const weights = new Map([
  ['VTI', 0.3], ['AVUV', 0.1], ['VXUS', 0.2], ['SGOL', 0.2], ['DBMF', 0.2],
])
const header = 'index,date,asset,pre_nav,nav,cash,cash_weight,weight,drift,pnl,fee,contribution,turnover,cost_drag,portfolio_return,net_return,asset_value'

// Use an independent date + close-prices CSV in the order of its header.
// Existing runs can also supply the locked Rust oracle's own CSV output.
export function allocationOracle(file = process.env.LO2CIN4BT_ALLOCATION_ORACLE) {
  assert(file, 'Set LO2CIN4BT_ALLOCATION_ORACLE to a prices CSV or allocation_oracle.rs output')
  let csv = fs.readFileSync(file, 'utf8')
  const first = csv.split(/\r?\n/, 1)[0]
  if (first !== header) {
    const assets = first.split(',').slice(1)
    assert.deepEqual([...assets].sort(), [...weights.keys()].sort())
    const source = fileURLToPath(new URL('../../../tests/support/allocation_oracle.rs', import.meta.url))
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'allocation-oracle-'))
    const binary = path.join(dir, process.platform === 'win32' ? 'oracle.exe' : 'oracle')
    try {
      const build = spawnSync('rustc', ['+1.96.0', '--edition=2021', source, '-o', binary], { encoding: 'utf8' })
      assert.equal(build.status, 0, build.error?.message || build.stderr)
      const run = spawnSync(binary, [file, assets.map(asset => weights.get(asset)).join(','), '0.0015'], { encoding: 'utf8' })
      assert.equal(run.status, 0, run.error?.message || run.stderr)
      csv = run.stdout
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
  }

  const [columns, ...lines] = csv.trimEnd().split(/\r?\n/)
  assert.equal(columns, header)
  assert(lines.length > 0 && lines.length % weights.size === 0, 'Incomplete oracle output')
  const rows = lines.map(line => {
    const fields = line.split(',')
    assert.equal(fields.length, 17)
    const [index, date, asset] = fields
    assert.match(date, /^\d{4}-\d\d-\d\d$/)
    assert(fields.slice(3).every(v => v.trim() && Number.isFinite(Number(v))))
    return { index: Number(index), date, asset, nav: Number(fields[4]), weight: Number(fields[7]), contribution: Number(fields[11]) }
  })
  for (let i = 0; i < rows.length; i += weights.size) {
    const day = rows.slice(i, i + weights.size)
    assert.deepEqual(day.map(row => row.asset).sort(), [...weights.keys()].sort())
    assert(i === 0 || rows[i-1].date < day[0].date)
    assert(day.every(row => row.index === i / weights.size && row.date === day[0].date && row.nav === day[0].nav))
  }
  return rows
}
