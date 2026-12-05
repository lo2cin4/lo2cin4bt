import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { readFile, mkdir } from 'node:fs/promises'
import { resolve, extname, sep } from 'node:path'
import { chromium } from 'playwright'

const [previous, candidate, report, output] = process.argv.slice(2).map(path => resolve(path))
const manifest = JSON.parse(await readFile(resolve(report, 'static-report-manifest.json')))
const benchmarkFiles = new Set(Object.entries(manifest.routes)
  .filter(([key]) => key.endsWith('/account-benchmark-report')).map(([, value]) => value))
const matrixFiles = new Set(Object.entries(manifest.routes)
  .filter(([key]) => key.includes('/parameter-matrix?')).map(([, value]) => value))
const mime = { '.html': 'text/html', '.js': 'application/javascript', '.json': 'application/json', '.css': 'text/css', '.woff2': 'font/woff2' }
const receipts = []
const server = createServer(async (request, response) => {
  function send(status, type, body) {
    response.writeHead(status, { 'Content-Type': type, 'Cache-Control': 'no-store' })
    if (request.url !== '/favicon.ico') receipts.push({ path: request.url, status, bytes: Buffer.byteLength(body) })
    response.end(body)
  }
  try {
    const url = new URL(request.url, 'http://localhost')
    const [, version, path] = /^\/(old|new|member|missing|broken)\/(.+)$/.exec(url.pathname) ?? []
    if (url.pathname === '/favicon.ico') return send(204, 'text/plain', '')
    if (url.pathname === '/host') {
      const variant = url.searchParams.get('v')
      if (!['member', 'missing', 'broken'].includes(variant)) return send(404, 'text/plain', '')
      return send(200, 'text/html', '<!doctype html><meta name="viewport" content="width=device-width"><style>body{margin:0;background:#05070a}iframe{display:block;width:100%;border:0}</style><script>window.sizes=[];addEventListener("message",e=>{const f=document.querySelector("iframe");if(e.origin===location.origin&&e.source===f?.contentWindow&&e.data?.type==="lo2cin4bt:resize"){f.style.height=e.data.height+"px";sizes.push(e.data.height)}})</script><iframe title="Member report" src="/'+variant+'/index.html?embed=member&amp;captureScreenshot=1"></iframe>')
    }
    if (!path) return send(404, 'text/plain', '')
    const data = path === 'static-report-manifest.json' || /^data\/[a-f0-9]{64}\.json$/.test(path)
    const base = data ? report : version === 'old' ? previous : candidate
    if (path === 'static-report-manifest.json' && version === 'missing') {
      const routes = Object.fromEntries(Object.entries(manifest.routes).filter(([key]) => !key.endsWith('/account-benchmark-report')))
      return send(200, 'application/json', JSON.stringify({ ...manifest, routes }))
    }
    if (version === 'broken' && benchmarkFiles.has(path)) return send(200, 'application/json', '{')
    const file = resolve(base, path)
    if (!file.startsWith(base+sep)) return send(404, 'text/plain', '')
    if (matrixFiles.has(path)) {
      const matrix = JSON.parse(await readFile(file))
      return send(200, 'application/json', JSON.stringify({ ...matrix, shortlist_rows: [] }))
    }
    send(200, mime[extname(file)] || 'application/octet-stream', await readFile(file))
  } catch { send(404, 'text/plain', '') }
})
await new Promise(ok=>server.listen(0,'127.0.0.1',ok))
const origin = 'http://127.0.0.1:'+server.address().port
let browser
const results=[]
try {
  await mkdir(output)
  browser=await chromium.launch({channel:'msedge'})
  for (const width of [1440,390]) for (const variant of ['old','new','member','missing','broken']) {
    const embedded=['member','missing','broken'].includes(variant)
    const ctx=await browser.newContext({viewport:{width,height:900}})
    await ctx.route('**/*',route=>new URL(route.request().url()).origin===origin?route.continue():route.abort())
    const page=await ctx.newPage(), errors=[]
    page.on('pageerror',error=>errors.push(error.message))
    page.on('console',msg=>{if(msg.type()==='error')errors.push(msg.text())})
    const start=receipts.length
    const options = variant === 'old' ? '&embed=member' : ''
    await page.goto(embedded ? origin+'/host?v='+variant : origin+'/'+variant+'/index.html?captureScreenshot=1'+options)
    const scope=embedded?page.frameLocator('iframe'):page
    await scope.locator('.metrics-subnav').first().waitFor()
    assert.equal(await scope.locator('html').getAttribute('data-embed'),embedded?'member':null)
    assert.equal(await scope.locator('.brand-title').isVisible(),!embedded)
    async function tab(name, key) {
      await scope.getByRole('link',{name,exact:true}).first().click()
      await scope.locator('main').evaluate((main,key)=>{
        if (!main.ownerDocument.defaultView.location.hash.startsWith('#/'+key)) throw Error('Wrong route')
      },key)
      if (embedded) await scope.locator('html').evaluate(html=>{
        if (new URL(html.ownerDocument.URL).searchParams.get('embed')!=='member') throw Error('Embed lost')
      })
    }
    await tab('參數矩陣','matrix')
    const details=scope.getByRole('button',{name:'明細',exact:true}).first()
    await details.waitFor()
    await details.evaluate(button=>button.click())
    const detail=scope.locator('.matrix-detail-section')
    await detail.waitFor()
    if (embedded) {
      assert.equal(await detail.locator('.matrix-candidate-source').count(),0)
      assert.equal(await detail.getByText('未提供保存角色',{exact:true}).count(),0)
    } else {
      assert.equal(await detail.locator('.matrix-candidate-source').count(),1)
      await detail.getByText('未提供保存角色',{exact:true}).waitFor()
    }
    if (variant === 'new' || variant === 'member') {
      await detail.screenshot({path:resolve(output,variant+'-matrix-'+width+'.png')})
    }
    await tab('回測結果','backtests')
    const board=scope.getByTestId('perpetual-trade-quality')
    await board.locator('.trade-analysis-plot').last().waitFor({timeout:60000})
    await page.waitForLoadState('networkidle')
    if (embedded) {
      assert.equal(await scope.getByTestId('native-benchmark-error').count(),0)
      assert.equal(await scope.getByTestId('native-benchmark-status').count(),0)
      assert.equal(await scope.getByTestId('market-price-reference').count(),0)
      assert.equal(await scope.getByTestId('native-benchmark-summary').count(),variant==='member'?1:0)
      const summary=await board.locator('.member-trade-summary').boundingBox()
      const winRate=await board.locator('.trade-quality-primary').boundingBox()
      assert.ok(summary && winRate)
      if (width===1440) {
        assert.ok(Math.abs(summary.y-winRate.y)<2 && winRate.x>=summary.x+summary.width)
        assert.ok(Math.abs(summary.width-winRate.width)<2)
      } else {
        assert.ok(Math.abs(summary.x-winRate.x)<2 && winRate.y>=summary.y+summary.height)
      }
      assert.equal(await board.evaluate(el=>getComputedStyle(el).gridTemplateColumns.split(' ').length),width===1440?2:1)
      await page.waitForFunction(()=>{
        const f=document.querySelector('iframe'), d=f?.contentDocument
        return window.sizes.length>1&&d&&f.clientHeight>=d.documentElement.scrollHeight&&f.clientWidth>=d.documentElement.scrollWidth
      },null,{timeout:15000})
      await page.evaluate(()=>scrollTo(0,0))
    } else {
      await scope.getByTestId('market-reference-unavailable').waitFor()
    }
    await page.screenshot({path:resolve(output,variant+'-backtests-'+width+'.png'),fullPage:true,timeout:45000})
    await tab('前向分析 (WFA)','wfa')
    await scope.locator('.js-plotly-plot').first().waitFor({timeout:60000})
    await page.waitForLoadState('networkidle')
    const requests=receipts.slice(start).filter(item=>!item.path.startsWith('/host'))
    const fonts=requests.filter(item=>/ShipporiMincho.*\.woff2/i.test(item.path))
    if (embedded) assert.equal(fonts.length,0)
    const benchmarkRequests=requests.filter(item=>benchmarkFiles.has(item.path.replace(/^\/[^/]+\//,''))).length
    if (variant==='missing') assert.equal(benchmarkRequests,0)
    if (variant==='broken') assert.ok(benchmarkRequests>0)
    assert.deepEqual(errors,[])
    results.push({width,variant,fontRequests:fonts.length,fontBytes:fonts.reduce((s,f)=>s+f.bytes,0),
      totalBytes:requests.reduce((s,f)=>s+f.bytes,0),benchmarkRequests,
      resizeHeights:embedded?await page.evaluate(()=>window.sizes):[],consoleErrors:0})
    console.log(JSON.stringify(results.at(-1)))
    await ctx.close()
  }
} finally {
  await browser?.close()
  await new Promise(ok=>server.close(ok))
}
