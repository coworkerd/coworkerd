// Standalone U5 measurement. No remote endpoint and no global container operations.
import assert from 'node:assert/strict';
import { appendFileSync, existsSync } from 'node:fs';
import { mkdir, mkdtemp, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { parseArgs } from 'node:util';
import { fixtureStore } from '../fixture-store.mjs';
import { Logs } from './logs.mjs';
import { RollingCluster } from './versions.mjs';
import { measure } from './measure.mjs';
import { candidate, release } from './proof.mjs';

const { values } = parseArgs({options:{
  kernel:{type:'string'},old:{type:'string'},out:{type:'string'},tool:{type:'string'},
  smoke:{type:'boolean',default:false},ack:{type:'string'},
}});
for(const key of ['kernel','old','out','tool']) assert.ok(values[key],'missing --'+key);
const {smoke}=values;
const [kernel,old,out,tool]=[values.kernel,values.old,values.out,values.tool].map(p=>resolve(p));
assert.ok(existsSync(join(old,'VERSION')) && existsSync(join(kernel,'coworkerd-threaded')));
assert.ok(existsSync(tool) && existsSync(join(tool,'..','known-kinds.json')));
if(values.ack) assert.ok(!existsSync(values.ack),'use a new failure acknowledgement file');
await mkdir(out,{mode:0o700});
const save=(name,data)=>writeFile(join(out,name+'.json'),JSON.stringify(data)+'\n',{flag:'wx',mode:0o600});
function emit(event,data) {
  const line=JSON.stringify({at:Date.now(),event,data});
  appendFileSync(join(out,'timeline.jsonl'),line+'\n',{mode:0o600});
  if(!['ack','application','backlog','uptime-sample','partner-sample','partner-terms'].includes(event)) console.log('U5',line);
}
const logs=new Logs(out,tool,emit);
const cluster=new RollingCluster(await mkdtemp(join(tmpdir(),'u5-')), {old,kernel,logs,emit});
let incident=false;
async function fail(phase,details) {
  const first=!incident;
  incident=true;
  emit('FAIL',{phase,...details});
  // A live 503 diagnostic must follow the public incident report.
  if (first && details.status===503 && values.ack) {
    const until=Date.now()+10*60*1000;
    while(!existsSync(values.ack)) {
      assert.ok(Date.now()<until,'503 reported locally, no acknowledgement received');
      await delay(1000);
    }
  }
}
emit('start',{project:cluster.project,smoke,candidate,release});
try {
  await cluster.start();
  await cluster.observeStore();
  for (const node of cluster.nodes) await cluster.verify(node);
  await measure(cluster,{emit,save,fail,smoke});
} catch(error) {
  await fail('run',{error:String(error.message).slice(0,800)});
  await save('failure',{error:error.stack});
} finally {
  try {
    if (cluster.started) {
      try {
        const summary=await cluster.finish();
        if (summary.kinds.some(k=>k.new)) emit('NEW',{summary:summary.summary});
      } catch(error) {
        await fail('log-capture',{error:String(error.message).slice(0,500)});
        await save('capture-failure',{error:error.stack,errors:error.errors?.map(e=>e.stack)});
      }
      await save('delete-replies',cluster.deletes);
      if (logs.retain) {
        await save('overlap-listing',await fixtureStore(cluster,'list','do/'));
        await save('overlap-sizes',await fixtureStore(cluster,'sizes','do/'));
      }
    }
  } finally {
    try { await cluster.close(); }
    catch(error) {
      await fail('teardown',{error:String(error.message).slice(0,500)});
      await save('teardown-failure',{error:error.stack});
    }
  }
}
emit('finished',{smoke,incident,streams:logs.files.size});
if(incident) process.exitCode=1;
