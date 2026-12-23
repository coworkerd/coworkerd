import assert from 'node:assert/strict';
import test from 'node:test';
import { deploymentPuts, reads, trialEvidence } from './trials.mjs';

const target = '/v1/tenants/alfa/workers/probe/versions/v1';
test('a timestamped API log separates a maintenance interruption and unrelated PUTs',()=>{
  const log = (path,status) => '2026-12-23T20:23:51.347903000+08:00 [control] ' +
    JSON.stringify({event:'request',method:'PUT',path,status,observedAtUnixMs:7000,elapsedMs:6492,
      code:status===503?'TRIAL_UNAVAILABLE':null});
  const records = deploymentPuts([log(target,503), '[control] tenant maintenance interrupted: operation timed out',
    log(target+'1',200),log(target,200)].join('\n'));
  assert.deepEqual(records.map(r=>[r.status,r.code]),[[503,'TRIAL_UNAVAILABLE'],[200,null]]);
});

const trial = { startedAtUnixMs:100,observedAtUnixMs:5100,workerId:'alfa/probe',
  versionId:'v1',definitionHash:'a'.repeat(64) };
test('only node reads in the trial, including late replies but excluding them from the deadline count',()=>{
  const file = { from:'node',type:'modules',method:'GET',at:100,id:1,reply:32,status:200 };
  const trace = [file,{...file,at:99},{...file,at:5100},{...file,at:5090,id:2},
    {...file,from:'api'},{...file,method:'HEAD'},{...file,type:'packages'},
    {...file,at:240},{...file,id:3,failed:true,status:undefined}];
  assert.deepEqual(reads(trace,trial),{started:4,distinct:3,okByEnd:2,okTotal:3,failed:1});
});

test('do not reuse the prior verdict on an idempotent deployment or a missing trial',()=>{
  const state = { trialLoads:1,recentTrials:[trial] };
  assert.deepEqual(trialEvidence(state,1,[]),[]);
  assert.equal(trialEvidence(state,0,[])[0].definitionHash,trial.definitionHash);
  assert.throws(()=>trialEvidence({...state,trialLoads:2},1,[]));
  assert.throws(()=>trialEvidence({...state,recentTrials:[{...trial,versionId:'v2'}]},0,[]));
});
