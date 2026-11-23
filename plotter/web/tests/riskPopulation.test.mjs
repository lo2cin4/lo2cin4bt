import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import test from 'node:test'
import ts from 'typescript'
import React from 'react'
import {renderToStaticMarkup} from 'react-dom/server'
const source=readFileSync(new URL('../src/pages/BacktestsPage.tsx',import.meta.url),'utf8')
const excerpt=source.slice(source.indexOf('function pickLongestRecoveryEpisode'),source.indexOf('export function validCashAttribution'))
const plots=[]
const context={React,asNumber:v=>typeof v==='number'&&Number.isFinite(v)?v:null,formatWholeOrDecimal:v=>v==null?'—':String(v),formatNumber:v=>String(v),formatMetric:(_k,v)=>String(v),labelWithHint:label=>label,toTimeMs:v=>v?Date.parse(v):null,makeChartLayout:v=>v,plotConfig:{},SectionCard:({title,subtitle,children})=>React.createElement('section',null,title,subtitle,children),InfoHint:({body})=>React.createElement('i',null,body),MissingState:({message})=>React.createElement('p',null,message),Plot:props=>{plots.push(props);return React.createElement('div')}}
vm.runInNewContext(ts.transpile(excerpt,{jsx:ts.JsxEmit.React,module:ts.ModuleKind.None})+';this.Panel=RiskDiagnosticsPanel',context)
const diagnostics={serial_correlation:{return_source:'closed_trades',sample_count:176,lags:[{lag:1,acf:-.049}]},profit_concentration:{return_source:'closed_trades',profitable_trade_count:38,lorenz_curve:[{trade_share:0,profit_share:0},{trade_share:1,profit_share:1}]},recovery_time:{recovered_count:60,unrecovered_count:1,percentiles:{p50_periods:6,p75_periods:31,p90_periods:146.1,max_periods:682}}}
test('explicit interval basis changes labels while retaining values',()=>{plots.length=0;const html=renderToStaticMarkup(React.createElement(context.Panel,{diagnostics,equitySeries:[],tradeBasis:'portfolio_value_intervals',language:'en'}));assert.match(html,/Portfolio intervals/);assert.match(html,/ACF input: 176/);assert.match(html,/6 periods/);assert.match(html,/60/);assert.equal(plots[1].layout.xTitle,'Cumulative Positive intervals');assert.equal(plots[0].data[0].y[0],-.049)})
test('unknown basis or non-trade source is never inferred as intervals',()=>{for(const [tradeBasis,source] of [[undefined,'closed_trades'],['portfolio_value_intervals','equity_periods']]){const d={...diagnostics,serial_correlation:{...diagnostics.serial_correlation,return_source:source},profit_concentration:{...diagnostics.profit_concentration,return_source:source}};const html=renderToStaticMarkup(React.createElement(context.Panel,{diagnostics:d,equitySeries:[],tradeBasis,language:'en'}));assert.doesNotMatch(html,/Portfolio intervals/);assert.match(plots.at(-1).layout.xTitle,/Winning trades/)}})
