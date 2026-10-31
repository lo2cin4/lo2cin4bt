import test from 'node:test'
import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import ts from 'typescript'
const context={exports:{}}
vm.runInNewContext(ts.transpileModule(readFileSync(new URL('../src/components/matrixComparison.ts',import.meta.url),'utf8'),{compilerOptions:{module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2020}}).outputText,context)
const {mergeMatrixCandidates,sortMatrixCandidates,matrixComparisonScale}=context.exports
test('one identity retains canonical value and all roles; signed/zero/null sort does not rewrite saved ranks',()=>{
 const main=[{backtest_id:'positive',sharpe:2,rank:4},{backtest_id:'zero',sharpe:0,rank:3},{backtest_id:'negative',sharpe:-1,rank:2},{backtest_id:'missing',sharpe:null,rank:1}]
 const roles=[{backtest_id:'positive',sharpe:999,representative_type:'Top Trial'},{backtest_id:'positive',representative_type:'Cluster Median'},{backtest_id:'missing',sharpe:9},{backtest_id:'role-only',sharpe:.5}]
 const before=JSON.stringify([main,roles]),merged=mergeMatrixCandidates(main,roles)
 assert.equal(merged.length,5);assert.equal(merged[0].roles.length,2);assert.equal(merged[0].sharpe,2);assert.equal(merged.find(r=>r.backtest_id==='missing').sharpe,null)
 assert.equal(Array.from(sortMatrixCandidates(merged,'sharpe','desc'),r=>r.backtest_id).join(','),'positive,role-only,zero,negative,missing')
 assert.equal(Array.from(sortMatrixCandidates(merged,'sharpe','asc'),r=>r.backtest_id).join(','),'negative,zero,role-only,positive,missing')
 assert.equal(JSON.stringify([main,roles]),before);assert.equal(merged[0].rank,4)
})
test('all rows share one zero baseline, negative extends left, missing draws no bar and zero stays zero',()=>{
 const scale=matrixComparisonScale([-2,0,4,null,NaN,Infinity])
 assert.equal(scale.min,-2);assert.equal(scale.max,4)
 assert.equal(scale.bar(-2).left,0);assert.equal(scale.bar(-2).width,scale.zero)
 assert.equal(scale.bar(4).left,scale.zero);assert(Math.abs(scale.bar(4).width-(100-scale.zero))<1e-10)
 assert.equal(scale.bar(0).left,scale.zero);assert.equal(scale.bar(0).width,0)
 assert.equal(scale.bar(null),null);assert.equal(scale.bar(NaN),null)
 const positive=matrixComparisonScale([1,4]);assert.equal(positive.bar(1).width,25);assert.equal(positive.bar(4).width,100)
 assert.equal(matrixComparisonScale([0]).bar(0).width,0)
})
