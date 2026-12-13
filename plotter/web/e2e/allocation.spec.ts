import { test, expect } from '@playwright/test'
import fs from 'node:fs'
import path from 'node:path'
import crypto from 'node:crypto'
import { allocationOracle } from './allocationOracle'
const root=process.env.LO2CIN4BT_ALLOCATION_ROOT!
const evidence=process.env.LO2CIN4BT_ALLOCATION_EVIDENCE!
if (!root || !evidence || !process.env.LO2CIN4BT_E2E_BASE_URL || /:242[45](\/|$)/.test(process.env.LO2CIN4BT_E2E_BASE_URL)) throw new Error('Dedicated allocation server and output roots required')
function save(name:string,value:unknown) {fs.writeFileSync(path.join(evidence,name),JSON.stringify(value,null,2),{flag:'wx'})}
function inventory() {
 const result:Record<string,string>={}
 function walk(dir:string) {for(const item of fs.readdirSync(dir,{withFileTypes:true})) {const p=path.join(dir,item.name); if(item.isDirectory())walk(p);else result[path.relative(root,p)]=crypto.createHash('sha256').update(fs.readFileSync(p)).digest('hex')}}
 walk(path.join(root,'outputs/app'));return result
}
test('allocation config -> real FIFO -> Rust -> saved detail -> reopen without rerun',async({page,request})=>{
 test.setTimeout(180_000)
 await page.setViewportSize({width:1600,height:1000})
 const errors:string[]=[]; const posts:string[]=[]
 page.on('pageerror',e=>errors.push(e.message))
 page.on('request',r=>{if(r.method()==='POST')posts.push(r.url())})
 await page.goto('/run-center')
 const checkbox=page.locator('.selector-card input[type="checkbox"]')
 await expect(checkbox).toHaveCount(1)
 await checkbox.check()
 await page.screenshot({path:path.join(evidence,'01-config-selected.png'),fullPage:true})
 const responsePromise=page.waitForResponse(r=>r.url().endsWith('/api/app/batches')&&r.request().method()==='POST')
 await page.locator('.run-submit-button').nth(1).click()
 const response=await responsePromise;expect(response.status()).toBe(200)
 const submitted=await response.json();save('browser-submitted.json',submitted)
 expect(submitted.jobs).toHaveLength(1)
 let batch:any
 await expect.poll(async()=>{const r=await request.get(`/api/app/batches/${submitted.batch_id}`);batch=await r.json();return batch.status},{timeout:120_000,intervals:[500,1000,2000]}).toBe('completed')
 save('browser-completed.json',batch)
 const run=batch.jobs[0].run_id
 expect(batch.jobs[0].process.exit_observed).toBe(true)
 expect(batch.jobs[0].resources.capacity_held).toBe(false)
 await expect(page.locator('.run-card').filter({hasText:run}).locator('a[href*="/metrics"]')).toBeVisible()
 await page.locator('.run-card').filter({hasText:run}).locator('a[href*="/metrics"]').click()
 await expect(page).toHaveURL(/\/metrics/)
 const overview=await (await request.get(`/api/app/metrics/${run}/overview`)).json()
 save('browser-overview.json',overview)
 const candidate=overview.rows[0].backtest_id
 expect(candidate).toBe('allocation_22a:single_backtest:fixed')
 const endpoint=`/api/app/backtests/${run}/${encodeURIComponent(candidate)}`
 await page.goto(`/metrics/backtests?runId=${run}&backtestId=${encodeURIComponent(candidate)}`)
 const contribution=page.locator('[data-screenshot-section="asset_contribution"]')
 await expect(contribution).toBeVisible({timeout:30000})
 for(const asset of ['VTI','AVUV','VXUS','SGOL','DBMF']) await expect(contribution).toContainText(asset)
 const equitySection=page.locator('section.section-card').filter({has:page.locator('.section-title').filter({hasText:/投資組合資金曲線與基準比較|Portfolio Equity vs Benchmark/})})
 await equitySection.scrollIntoViewIfNeeded()
 await expect(equitySection.locator('.js-plotly-plot .scatterlayer .js-line').first()).toBeVisible({timeout:45000})
 const chart=await equitySection.locator('.js-plotly-plot').evaluate((el:any)=>({x:el.data[0].x,y:el.data[0].y,path:el.querySelector('.scatterlayer .js-line')?.getAttribute('d')}))
 expect(chart.x).toHaveLength(256)
 expect(chart.y).toHaveLength(256)
 expect(chart.path?.length).toBeGreaterThan(10)
 save('equity-render.json',chart)
 await page.screenshot({path:path.join(evidence,'04-equity-viewport.png')})
 const timeline=page.locator('[data-screenshot-section="allocation_timeline"]')
 await timeline.scrollIntoViewIfNeeded()
 await expect(timeline.locator('.js-plotly-plot .scatterlayer .js-fill').first()).toBeVisible({timeout:30000})
 const allocation=await timeline.locator('.js-plotly-plot').evaluate((el:any)=>el.data.map((trace:any)=>({name:trace.name,x:trace.x,y:trace.y})))
 expect(allocation.map((x:any)=>x.name).sort()).toEqual(['AVUV','DBMF','SGOL','VTI','VXUS'])
 save('allocation-render.json',allocation)
 await page.screenshot({path:path.join(evidence,'05-allocation-viewport.png')})
 await page.screenshot({path:path.join(evidence,'02-result.png'),fullPage:true})
 const detailResponse=await request.get(endpoint);expect(detailResponse.status()).toBe(200)
 const detail=await detailResponse.json();save('browser-detail.json',detail)
 expect(chart.x).toEqual(detail.equity_series.map((point:any)=>point.time))
 expect(chart.y).toEqual(detail.equity_series.map((point:any)=>point.value))
 expect(detail.asset_contribution_rows).toHaveLength(5)
 expect(detail.equity_series).toHaveLength(256)
 expect(detail.asset_contribution_summary.portfolio_total_return).toBeCloseTo(0.04947511432564733,11)
 expect(detail.asset_contribution_summary.total_asset_contribution).toBeCloseTo(0.049952013450930685,11)
 expect(detail.asset_contribution_summary.residual_and_compounding).toBeCloseTo(-0.000476899125283356,11)
 const oracle = allocationOracle()
 const days = new Map<string, number>()
 const totals = new Map<string, number>()
 for (const row of oracle) {
   days.set(row.date, row.nav)
   totals.set(row.asset, (totals.get(row.asset) ?? 0) + row.contribution)
 }
 const curve = detail.equity_series
 // Some detail projections include the prior closing balance as a baseline.
 const offset = curve.length - days.size
 expect([0, 1]).toContain(offset)
 if (offset) {
   expect(curve[0].value).toBe(100)
   expect(curve[0].time.slice(0, 10) < oracle[0].date).toBe(true)
 }
 let i = offset
 for (const [date, nav] of days) {
   expect(curve[i].time.slice(0, 10)).toBe(date)
   expect(curve[i++].value).toBeCloseTo(nav, 9)
 }
 expect(detail.asset_contribution_rows.map((row:any) => row.asset).sort()).toEqual([...totals.keys()].sort())
 for (const row of detail.asset_contribution_rows) {
   expect(row.return_contribution).toBeCloseTo(totals.get(row.asset)!, 11)
 }
 for (const trace of allocation) {
   const values = new Map(oracle.filter(row => row.asset === trace.name).map(row => [row.date, row.weight]))
   expect(trace.x.length).toBeGreaterThan(0)
   expect(trace.x).toHaveLength(trace.y.length)
   trace.x.forEach((date:string, index:number) => {
     expect(trace.y[index]).toBeCloseTo(values.get(date.slice(0, 10))!, 11)
   })
 }
 save('browser-oracle.json',{run_id:run, candidate, days:days.size, contributions:Object.fromEntries(totals)})
 const before=inventory()
 const jobsBefore=await (await request.get(`/api/app/batches/${submitted.batch_id}`)).json()
 await page.goto('/run-center')
 await page.goto(`/metrics/backtests?runId=${run}&backtestId=${encodeURIComponent(candidate)}`)
 await expect(contribution).toContainText('VTI')
 await page.reload()
 await expect(contribution).toContainText('DBMF')
 const again=await (await request.get(endpoint)).json()
 expect(again).toEqual(detail)
 const after=inventory(); expect(after).toEqual(before)
 expect(await (await request.get(`/api/app/batches/${submitted.batch_id}`)).json()).toEqual(jobsBefore)
 expect(posts.filter(x=>x.endsWith('/api/app/batches'))).toHaveLength(1)
 expect(errors).toEqual([])
 save('browser-reopen.json',{run_id:run,candidate,root,before,after,posts,errors})
 await page.screenshot({path:path.join(evidence,'03-reopened.png'),fullPage:true})
})
