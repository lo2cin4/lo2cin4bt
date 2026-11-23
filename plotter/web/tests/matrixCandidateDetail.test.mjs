import test from 'node:test'
import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import ts from 'typescript'
const context={exports:{}}
vm.runInNewContext(ts.transpileModule(readFileSync(new URL('../src/components/matrixCandidateDetail.ts',import.meta.url),'utf8'),{compilerOptions:{module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2020}}).outputText,context)
const adapt=value=>context.exports.matrixCandidateDetail(value,'run','candidate'),identity={run_id:'run',candidate_id:'candidate'}
test('cash page keeps true loaded records and source pagination distinct from total, missing section unavailable',()=>{
 const result=adapt({...identity,schema_version:'cash_ledger_detail.v1',result_type:'cash_spot',cash_financial_events:{...identity,schema_version:'cash_financial_detail.v1',detail_availability:'full',rows:{orders:[{order_id:'real'}],fills:[],marks:[]},retention:{event_count:'9474'},pagination:{has_next:true}},cash_valuation:{...identity,schema_version:'cash_valuation_detail.v1',status:'available',rows:[{nav_atoms:'12345'}],pagination:{total_count:4421,has_more:true}}})
 assert.equal(result.kind,'cash');assert.equal(result.sections[0].rows.length,1);assert.equal(result.sections[0].total,'9474');assert.equal(result.sections[0].hasMore,true);assert.equal(result.sections[1].rows[0].row.nav_atoms,'12345');assert.equal(result.sections[1].total,4421)
 const missing=adapt({...identity,schema_version:'cash_ledger_detail.v1',result_type:'cash_spot'});assert.equal(missing.sections[0].rows,null);assert.equal(missing.sections[1].rows,null)
})
test('legacy sections retain independent availability and true empty rows',()=>{
 const payload={...identity,schema_version:'candidate_detail_api.v1',status:'available',bar_time_audit:{mappings:[{mapping:'saved'}],terminal_decisions:[]},timeline:{events:[{event:'saved'}]}}
 const result=adapt(payload);assert.equal(result.kind,'legacy');assert.equal(result.audit[0].row.mapping,'saved');assert.equal(result.timeline[0].row.event,'saved')
 const partial=adapt({...payload,timeline:{}});assert.equal(partial.kind,'legacy');assert.equal(partial.audit.length,1);assert.equal(partial.timeline,null)
 const empty=adapt({...payload,bar_time_audit:{mappings:[]}});assert.equal(empty.audit.length,0);assert.equal(empty.timeline.length,1)
 const absent=adapt({...identity,schema_version:'candidate_detail_api.v1',status:'available'});assert.equal(absent.kind,'legacy');assert.equal(absent.audit,null);assert.equal(absent.timeline,null)
})
test('summary-only never reads absent audit, unknown and wrong candidate are explicit unavailable',()=>{
 assert.equal(adapt({...identity,schema_version:'candidate_detail_artifact.v1',status:'summary_available'}).kind,'summary')
 assert.equal(adapt({...identity,schema_version:'future.v9'}).kind,'unavailable');assert.equal(adapt({...identity,candidate_id:'wrong',status:'summary_available'}).kind,'unavailable')
})

test('legacy projected v2 respects explicit unavailability and identity proof',()=>{
 const value={...identity,schema_version:'candidate_detail_api.v2',contract_id:'lo2cin4bt.candidate_detail_artifact.v1',status:'available',source:'legacy_candidate_detail_adapter',validation:{source_projection_verified:true},bar_time_audit:{mappings:[],terminal_decisions:[],availability:{status:'unavailable'}},timeline:{events:[],daily_events:[]}}
 const result=adapt(value);assert.equal(result.kind,'legacy');assert.equal(result.audit,null);assert.equal(result.timeline,null)
 assert.equal(adapt({...value,validation:{source_projection_verified:false}}).kind,'unavailable')
})
