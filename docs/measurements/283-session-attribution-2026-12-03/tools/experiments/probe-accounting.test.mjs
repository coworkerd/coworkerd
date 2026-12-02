import assert from 'node:assert/strict';
import { accountProbes } from './probe-accounting.mjs';
const before={'node-1':{identity:{processId:'p0',generation:1}}};
const app={nodeId:'node-1',invocationId:'node-1.1-invocation-1',processId:'p0',processGeneration:1,target:'t/w@v1',definitionHash:'hash',observedAtUnixMs:1100};
const probe={...app,invocationId:'node-1.1-load-1',forInvocationId:app.invocationId,ok:true,observedAtUnixMs:1150};
const log=(a,p)=>'[execution] '+JSON.stringify(a)+'\n[load-check] '+JSON.stringify(p)+'\n';
assert.equal(accountProbes(log(app,probe),before,1000,2000).counts['node-1'],1);
for(const changed of [{ok:false},{processGeneration:2},{observedAtUnixMs:1001},{forInvocationId:'missing'},{definitionHash:'wrong'}])
 assert.equal(accountProbes(log(app,{...probe,...changed}),before,1000,2000).counts['node-1'],0);
assert.throws(()=>accountProbes(log(app,probe)+'[load-check] '+JSON.stringify(probe)+'\n',before,1000,2000));
assert.equal(accountProbes(log(app,probe)+'[execution] '+JSON.stringify(app)+'\n',before,1000,2000).counts['node-1'],0);
console.log('PASS linked success, failure, generation, boundary, missing identity, definition and duplicate checks');
