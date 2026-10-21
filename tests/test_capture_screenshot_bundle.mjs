// Tiny synthetic DOM fixture only; never connects to the financial app/API.
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import http from 'node:http'
import os from 'node:os'
import path from 'node:path'
import {execFile} from 'node:child_process'
import {promisify} from 'node:util'
import {fileURLToPath} from 'node:url'

const execute = promisify(execFile)
const repo = path.resolve(path.dirname(fileURLToPath(import.meta.url)),'..')
const contract = JSON.parse(await fs.readFile(path.join(repo,'app/contracts/perpetual-screenshot-bundle-v1.contract.json'),'utf8'))
const legacy = JSON.parse(await fs.readFile(path.join(repo,'app/contracts/screenshot-bundle-v1.contract.json'),'utf8'))
const root = process.env.LO2CIN4BT_CAPTURE_FIXTURE_ROOT || await fs.mkdtemp(path.join(os.tmpdir(),'capture-plan-fixture-'))
await fs.mkdir(root,{recursive:true})
const runId='fixture-run',backtestId='非SMA:CONFIG:α'
let scenario='full',requests=[]
const server=http.createServer((req,res)=>{
  requests.push(req.url)
  const captures=scenario==='legacy' ? legacy.captures : contract.captures.filter(item=>item.materializations.includes(scenario==='summary'?'summary_only':'full'))
  const sections=captures.map(item=>{
    const id=item.sections[0]
    const state=scenario==='error' && item.required ? 'error' : id==='perpetual_price' ? 'unavailable' : id==='perpetual_equity_curve' ? 'loading' : 'ready'
    return `<section data-screenshot-section="${id}" data-capture-state="${state}" data-capture-reason="${state==='error'?'fixture_error':'fixture_source_missing'}"><h2>${id}</h2><p>Synthetic fixture content</p></section>`
  }).join('')
  res.writeHead(200,{'content-type':'text/html; charset=utf-8'})
  res.end(`<style>body{background:#eee}section{height:80px;background:white;margin:8px;padding:10px}</style><main data-capture-run-id="${runId}" data-capture-candidate-id="${scenario==='identity'?'foreign':backtestId}">${sections}</main><script>setTimeout(()=>{const e=document.querySelector('[data-screenshot-section="perpetual_equity_curve"]');if(e)e.dataset.captureState='ready'},1000)</script>`)
})
await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve))
const base=`http://127.0.0.1:${server.address().port}`
const outcomes=[]
try {
  for(const mode of ['full','summary','error','identity','bad_plan','legacy']) {
    scenario=mode;requests=[]
    const output=path.join(root,mode);await fs.mkdir(output)
    const args=[path.join(repo,'scripts/capture_screenshot_bundle.mjs'),'--base-url',base,'--run-id',runId,'--backtest-id',backtestId,'--output-dir',output,'--mosaic','false']
    if(mode!=='legacy') {
      const materialization=mode==='summary'?'summary_only':'full'
      const plan={...contract,schema_version:contract.plan_schema_version,contract_schema_version:contract.schema_version,
        run_id:runId,backtest_id:mode==='bad_plan'?'foreign':backtestId,result_type:'usdt_perpetual',result_materialization:materialization,
        captures:contract.captures.filter(item=>item.materializations.includes(materialization))}
      const planPath=path.join(output,'capture-plan.json');await fs.writeFile(planPath,JSON.stringify(plan),{flag:'wx'});args.push('--capture-plan',planPath)
    }
    let result
    try {result={code:0,...await execute(process.execPath,args,{env:process.env,timeout:60000,maxBuffer:1024*1024})}}
    catch(error) {result={code:error.code,stdout:error.stdout,stderr:error.stderr}}
    const pngs=(await fs.readdir(output)).filter(name=>name.endsWith('.png'))
    if(['error','identity','bad_plan'].includes(mode)) {
      assert.notEqual(result.code,0);assert.equal(result.stdout,'');assert.deepEqual(pngs,[])
      assert.match(result.stderr,mode==='error'?/fixture_error/:mode==='identity'?/identity_mismatch/:/plan schema or selected candidate identity differs/)
      if(mode==='bad_plan') assert.equal(requests.length,0)
      outcomes.push({mode,status:'expected fail-closed',pngs:0});continue
    }
    assert.equal(result.code,0,result.stderr)
    const parsed=JSON.parse(result.stdout)
    if(mode==='legacy') {
      assert.deepEqual(Object.keys(parsed),['captured'])
      assert.deepEqual(parsed.captured,legacy.captures.map(item=>item.filename))
      assert.equal(pngs.length,10)
      assert(requests.some(url=>url.startsWith('/metrics?')))
      assert(requests.some(url=>url.startsWith('/metrics/parameter-matrix?')))
    } else {
      assert.deepEqual(Object.keys(parsed),['schema_version','run_id','backtest_id','contract_schema_version','captured','skipped'])
      assert.equal(parsed.schema_version,'screenshot_capture_result.v1');assert.equal(parsed.run_id,runId);assert.equal(parsed.backtest_id,backtestId)
      assert.equal(parsed.contract_schema_version,contract.schema_version)
      assert.equal(parsed.captured.length,mode==='full'?6:1)
      assert.deepEqual(parsed.skipped,mode==='full'?[{filename:'perpetual_price.png',state:'unavailable',reason:'fixture_source_missing'}]:[])
      assert(requests.every(url=>!url.includes('/api/')))
    }
    for(const name of pngs) {
      const bytes=await fs.readFile(path.join(output,name));assert.equal(bytes.subarray(0,8).toString('hex'),'89504e470d0a1a0a')
    }
    outcomes.push({mode,status:'pass',pngs:pngs.length,captured:parsed.captured,skipped:parsed.skipped})
  }
  process.stdout.write(JSON.stringify({status:'pass',fixture_root:root,source:'synthetic local HTTP DOM only',outcomes},null,2)+'\n')
} finally {await new Promise(resolve=>server.close(resolve))}
