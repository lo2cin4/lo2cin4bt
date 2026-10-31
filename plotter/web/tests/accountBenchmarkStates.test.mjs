import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import {renderToStaticMarkup} from 'react-dom/server'
test('benchmark states distinguish summary, loading, missing, request and validation failures',()=>{
 let query={}
 const ctx={exports:{},React,require:name=>name==='@tanstack/react-query'?{useQuery:()=>query}:name==='./perpetualBenchmark'?{validBenchmark:r=>!!r?.valid}:name==='./metricPresentation'?{}:{}}
 vm.runInNewContext(ts.transpileModule(readFileSync(new URL('../src/components/AccountBenchmark.tsx',import.meta.url),'utf8'),{compilerOptions:{jsx:ts.JsxEmit.React,module:ts.ModuleKind.CommonJS}}).outputText,ctx)
 const render=detail=>renderToStaticMarkup(React.createElement(ctx.exports.AccountBenchmarkSummary,{detail:{result_type:'cash_ledger_only',...detail},runId:'r',candidateId:'c',language:'zh-Hant'}))
 query={}; assert.match(render({result_materialization:'summary_only'}),/摘要暫未查詢基準/)
 query={isFetching:true}; assert.match(render({}),/載入帳戶比較/)
 query={data:{valid:true,available:false,reason:'not_generated'}}; assert.match(render({}),/未保存基準帳戶/)
 query={error:new Error('network')}; assert.match(render({}),/帳戶比較載入失敗/)
 query={data:{valid:false}}; assert.match(render({}),/帳戶比較核對失敗/)
 query={}; assert.match(render({}),/尚未查詢帳戶比較/)
})
