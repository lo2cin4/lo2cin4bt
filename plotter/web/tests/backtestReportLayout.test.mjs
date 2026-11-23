import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import {renderToStaticMarkup} from 'react-dom/server'
const source=readFileSync(new URL('../src/components/BacktestReportLayout.tsx',import.meta.url),'utf8').replace(/^import .*$/gm,'')
const context={exports:{},React,SectionCard:({children,title})=>React.createElement('section',null,title,children)}
vm.runInNewContext(ts.transpileModule(source,{compilerOptions:{jsx:ts.JsxEmit.React,module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2022}}).outputText,context)
const {BacktestReportLayout,BacktestPerformance}=context.exports
for(const kind of ['cash','perpetual','portfolio','generic']) test(`${kind}: fixed report order, optional sections and capture grouping`,()=>{
  const props={performance:'PERFORMANCE',price:'PRICE',riskReturns:'RISK',trades:'TRADES',allocationExtras:'EXTRAS',records:'RECORDS',captureRiskTrades:kind==='portfolio'}
  const html=renderToStaticMarkup(React.createElement(BacktestReportLayout,props))
  const order=['PERFORMANCE','PRICE','RISK','TRADES','EXTRAS','RECORDS'].map(value=>html.indexOf(value))
  assert.ok(order.every((n,i)=>n>=0&&(i===0||n>order[i-1])))
  if(kind==='portfolio') assert.match(html,/data-screenshot-section="metrics2"[^>]*>RISKTRADES/)
  const missing=renderToStaticMarkup(React.createElement(BacktestReportLayout,{performance:'UNAVAILABLE'}))
  assert.match(missing,/UNAVAILABLE/); assert.doesNotMatch(missing,/PRICE|TRADES|RECORDS/)
})
test('shared performance uses one titled container and ordered metric/curve/benchmark content',()=>{
 const html=renderToStaticMarkup(React.createElement(BacktestPerformance,{language:'en',summary:'METRICS',curve:'CURVE',benchmark:'BENCHMARK'}))
 assert.match(html,/Strategy performance/); assert.ok(html.indexOf('METRICS')<html.indexOf('CURVE')&&html.indexOf('CURVE')<html.indexOf('BENCHMARK'))
})
test('report branches use shared layout and keep portfolio capture targets',()=>{
 const page=readFileSync(new URL('../src/pages/BacktestsPage.tsx',import.meta.url),'utf8')
 assert.equal((page.match(/<BacktestReportLayout\b/g)||[]).length,4)
 assert.equal((page.match(/<PerpetualBacktestSections\b/g)||[]).length,1)
 assert.equal((page.match(/queryKey:\['cash-analysis'/g)||[]).length,1)
 for(const id of ['best_summary','trade_return_distribution','drawdown_turnover','monthly_yearly_returns','portfolio_context','risk_gate_audit','allocation_timeline','effective_rebalance','allocation_changes']) assert.ok(page.includes(`"${id}"`),id)
 const portfolio=page.slice(page.indexOf('function PortfolioBacktestDetail'),page.indexOf('const CASH_DETAIL_FAMILIES'))
 assert.ok(portfolio.indexOf('<RiskDiagnosticsPanel')>portfolio.indexOf('riskReturns={'))
 assert.ok(portfolio.indexOf('<RiskDiagnosticsPanel')<portfolio.indexOf('trades={'))
})
