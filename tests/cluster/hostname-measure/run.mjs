// Measure #1031 and #1082 on an isolated Compose project. No product timers change.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { appendFileSync, writeFileSync } from 'node:fs';
import { chmod, mkdir, mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { MeasuredCluster } from './images.mjs';
import { deploymentPuts, trialEvidence } from './trials.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { claimed, path, hosts, probe, traffic, summarize } from './probe.mjs';

const [kernel,tool,sampler,out,delayText,filesText,mode='hostname',release] = process.argv.slice(2).map((a,i) => i<4 ? resolve(a) : a);
const latency = Number(delayText), count = Number(filesText);
assert.ok(['hostname','trial','tool'].includes(mode));
const wide = mode === 'tool';
const trial = mode === 'trial';
if (wide) assert.ok(!release && latency===30 && count===150);
else if (trial) assert.ok(['30-150','15-150','30-50'].includes(delayText+'-'+filesText));
else assert.ok([5,30].includes(latency) && [5,150].includes(count));
const deployDelay = mode==='hostname' && latency===30 && count===150 ? 5 : latency;
const { measuredEntrypoint, StoreRates } = await import(sampler);
const source = release ? 'dda7eae0abf0' : 'ec169a7123b10268f4bebda63dc8e9640751b687';
await mkdir(out, { mode: 0o700 });
const save = (name,value) => writeFileSync(join(out,name), value, { flag: 'wx', mode: 0o600 });
const emit = (event,data) => {
  const line = JSON.stringify({ at: Date.now(), event, data });
  appendFileSync(join(out,'events.jsonl'), line+'\n', { mode: 0o600 });
  console.log('M31', line);
};
const dir = await mkdtemp(join(tmpdir(), 'measure-'));
const overlay = join(dir,'compose-delay.json');
const cluster = new MeasuredCluster(dir,kernel,AbortSignal.timeout(15*60000),{
  composeOverlay:overlay, singleNode:true,
  configureNode:()=>({storage:{endpoint:'http://node-delay:8333',
    credentialsFile:'/var/lib/coworkerd-secrets/server.json'}}),
});
if (release) cluster.release = resolve(release);
const node = cluster.nodes[0];
const observer = new StoreRates(join(out,'rates.jsonl'),emit);
const store = join(dir,'storage.sh');
const mount = (source,target) => ({type:'bind',source,target,read_only:true,bind:{create_host_path:false}});
const depends_on = { delay: { condition:'service_healthy' } };
await writeFile(store,measuredEntrypoint(await readFile(join(cluster.productRoot,'docker/storage-entrypoint.sh'),'utf8')));
await chmod(store,0o755);
await writeFile(overlay, JSON.stringify({ services:{
  storage:{volumes:[mount(store,'/usr/local/bin/coworkerd-storage')]},
  delay:{image:'node:22-trixie',user:'10001:10001',command:['node','/relay.mjs',String(latency),String(deployDelay)],
    volumes:[mount(join(import.meta.dirname,'relay.mjs'),'/relay.mjs')],
    networks:{backend:{aliases:['node-delay','api-delay']}},
    depends_on:{init:{condition:'service_completed_successfully'}},
    healthcheck:{test:['CMD','node','/relay.mjs','ping'],interval:'5s',timeout:'4s',retries:12}},
  [node]:{depends_on},
  apiserver:{depends_on,environment:{COWORKERD_STORAGE_ENDPOINT:'http://api-delay:8333'}},
}}));

async function project() {
  const t = await cluster.tenant('alfa');
  const update = await cluster.api(t.path,{method:'PATCH',body:{hostnames:[claimed]},timeout:60000});
  await cluster.waitForChange(t.path,update.change,{timeout:60000});
  const files = Object.fromEntries(Array.from({length:count-1},(_,i)=>['assets/f'+i+'.txt','asset '+i+'\n']));
  const main = "export default {fetch(){return new Response('alfa/probe:v1')}};";
  const wrangler = {assets:{directory:'./assets'}};
  const submit = () => cluster.deploy(t,'probe',main,{version:'v1',wrangler,files});
  return { t, submit, main, wrangler, files };
}

async function relayTrace() {
  const data = await cluster.compose(['exec','-T','delay','node','/relay.mjs','read'],{maxBuffer:32<<20});
  return JSON.parse(data);
}

async function measureDeployment() {
  const { t, submit } = await project();
  const attempts = latency===30 && count===150 ? 3 : 1;
  const api = await container('apiserver');
  const results = [];
  let previous = 0;
  for (let i=1; i<=attempts; i++) {
    await observer.quiet(cluster,'before-deploy-'+i);
    const started = Date.now();
    let position, error;
    try { position = await submit(); }
    catch (e) { error = e; }
    const state = await cluster.state(node);
    const trace = await relayTrace();
    save('relay-'+i+'.json',JSON.stringify(trace)+'\n');
    const puts = deploymentPuts(readLog(api));
    if (puts.length!==i && error) throw error;
    assert.equal(puts.length,i,'expected one deployment PUT per invocation');
    const put = puts.at(-1);
    assert.ok(put.observedAtUnixMs>=started);
    const trials = trialEvidence(state,previous,trace);
    previous = state.trialLoads;
    const result = { i, started, put, trials, held:state.durableShards.held.count, peak:observer.peak,
      cliSucceeded:!error, position:!!position };
    emit('trial-attempt',result);
    results.push(result);
    if (error && (!put.code || put.status<400 || !error.message.includes(put.code))) throw error;
    assert.equal(!error,put.status===200);
    assert.ok(trace.length && trace.every(r=>r.delay===latency));
    assert.ok(trace.every(r=>r.wait===undefined || r.wait>=latency));
    if (position) await cluster.waitForChange(t.path,position,{timeout:60000});
  }
  const hashes = [...new Set(results.flatMap(r=>r.trials.map(t=>t.definitionHash)))];
  emit('trial-summary',{ attempts, puts:results.map(r=>r.put), hashes,
    allUnavailable:results.every(r=>r.put.status===503 && r.put.code==='TRIAL_UNAVAILABLE') });
  assert.ok(hashes.length<=1,'different definitions tried');
  await verifyDeployment(t,results.some(r=>r.put.status===200));
}

async function verifyDeployment(t,accepted) {
  const worker = await cluster.api(t.path+'/workers/probe',{token:t.token,timeout:60000,
    status:accepted ? 200 : 404});
  emit('worker',{active:worker.activeVersion??null, versions:worker.versions?.length??0, code:worker.code});
  if (accepted) {
    assert.equal(worker.activeVersion,'v1');
    const reply=await probe(cluster.urls[node],false,'path',0,performance.now());
    emit('readback',reply);
    assert.equal(reply.status,200);
    assert.ok(reply.matched);
  }
  await inventory();
}

// Separate operator path, no prior deployment or other traffic in this cell.
async function measureTool() {
  const { adapt } = await import('../../../cli/adapter.mjs');
  const { t, main, wrangler, files } = await project();
  const root = join(dir,'project');
  const config = join(root,'wrangler.json');
  const output = join(dir,'package');
  await mkdir(join(root,'assets'),{recursive:true});
  await writeFile(join(root,'index.js'),main);
  await writeFile(config,JSON.stringify({name:'probe',main:'index.js',compatibility_date:'2026-10-01',...wrangler}));
  for (const [name,content] of Object.entries(files)) await writeFile(join(root,name),content);
  await adapt({config,output,workerId:'probe',versionId:'v1',pathPrefix:path});
  await cluster.command('chmod',['-R','a+rX',output]);
  const timeoutMs=15000;
  await observer.quiet(cluster,'before-tool');
  const started=Date.now();
  let answer,error;
  try {
    const report=await cluster.compose(['run','--rm','-T','--no-deps',
      '-e','COWORKERD_STORAGE_ENDPOINT=http://api-delay:8333','tool','upsert','--tenant',t.name,
      '--manifest','/work/manifest.json','--max-retries','0','--trial-timeout-ms',String(timeoutMs)],
      {timeout:180000,env:{COWORKERD_PROJECT_DIR:output}});
    answer=JSON.parse(report);
  } catch (e) { error=e; }
  const ended=Date.now();
  const state=await cluster.state(node);
  const trace=await relayTrace();
  save('relay-1.json',JSON.stringify(trace)+'\n');
  const trials=trialEvidence(state,0,trace);
  emit('tool-result',{started,ended,timeoutMs,trials,held:state.durableShards.held.count,peak:observer.peak,
    committed:!!answer?.change,attempts:answer?.attempts,changed:answer?.changed,
    toolStart:answer?.startedAtUnixMs,committedAt:answer?.committedAtUnixMs});
  if (error) throw error;
  assert.equal(answer.attempts,1);
  assert.ok(answer.changed && answer.change);
  await cluster.waitForChange(t.path,answer.change,{timeout:60000});
  await verifyDeployment(t,true);
  assert.equal(trials.length,1);
  assert.equal(trials[0].timeoutMs,timeoutMs);
  assert.ok(trials[0].ok && trials[0].dispatched);
  assert.ok(trace.every(r=>r.delay===latency && (r.wait===undefined || r.wait>=latency)));
  assert.ok(trace.some(r=>r.from==='api' && r.type==='modules' && r.method==='PUT' && r.at>=started));
}

async function deploy() {
  const { t, submit } = await project();
  const version = await submit();
  await cluster.waitForChange(t.path, version,{timeout:60000});
  if (deployDelay !== latency) {
    const active=await cluster.compose(['exec','-T','delay','node','/relay.mjs','measure']);
    assert.equal(active,String(latency));
    emit('switch-before-routes',{deployDelay,latency});
  }
  const routes = Object.values(hosts).map(host => ({host:host==='localhost'?'*':host,pathPrefix:path}));
  const route = await cluster.api(t.path+'/workers/probe/routes', {
    method:'PUT',token:t.token,body:{routes},timeout:60000,
  });
  await cluster.waitForChange(t.path,route.change,{timeout:60000});
  return inventory();
}

async function inventory() {
  const {keys} = await fixtureStore(cluster,'list','tenants/alfa/');
  const filesInStore = keys.filter(k=>/^tenants\/alfa\/modules\/[a-f0-9]{64}$/.test(k));
  const dirs = new Set(filesInStore.map(k=>k.split('/modules/')[0]));
  emit('files',{ count:filesInStore.length, tenants:dirs.size, packages:keys.filter(k=>k.includes('/packages/')).length,
    definitions:keys.filter(k=>k.includes('/definitions/')).length });
  assert.equal(dirs.size,1);
  assert.equal(new Set(filesInStore).size,count);
  return filesInStore.toSorted();
}

function readLog(id) {
  const result=spawnSync('sh',['-c','exec podman logs --timestamps "$1" 2>&1','logs',id],
    {encoding:'utf8',timeout:60000,maxBuffer:64<<20});
  assert.equal(result.status,0);
  assert.match(result.stdout,/^\d{4}-\d\d-\d\dT/m);
  return result.stdout;
}

function capture(id,service) {
  const raw=readLog(id);
  save(service+'.log',raw);
  return raw;
}
async function container(service) {
  const id = await cluster.compose(['ps','-a','-q',service],{cleanup:true});
  assert.match(id,/^[a-f0-9]{12,64}$/);
  const name = await cluster.command('docker',['inspect','--format','{{.Name}}',id],{cleanup:true});
  assert.ok(name.includes(cluster.project) && name.includes(service));
  return id;
}

async function closeAndCount() {
  const id = await container(node);
  const start = new Date().toISOString();
  await cluster.compose(['stop','--timeout','55',node],{timeout:85000,cleanup:true});
  const end = new Date().toISOString();
  const raw = capture(id,node);
  capture(await container('apiserver'),'apiserver');
  const overlap = raw.split('\n').filter(s=>s.includes('unverified overlapping partner original')).length;
  function run(name,flag) {
    const result=spawnSync('python3',['-I',tool,flag,'--window','node-stopped='+start+'..'+end,
      node+'='+join(out,node+'.log')],{encoding:'utf8',timeout:60000,maxBuffer:16<<20});
    assert.ok([0,1].includes(result.status),result.stderr);
    save(name,result.stdout);
    return result.stdout;
  }
  const report=JSON.parse(run('kinds.json','--json'));
  run('kinds.table','--summary');
  run('kinds.learn','--learn');
  emit('logs',{start,end,overlap,summary:report.summary,
    fresh:report.kinds.filter(k=>k.new).map(k=>[k.kind,k.total])});
  assert.deepEqual(report.filesWithoutCoworkerdLines,[]);
  assert.equal(overlap,0);
  assert.equal(await cluster.command('docker',['inspect','--format','{{.State.ExitCode}}',id],{cleanup:true}),'0');
}

async function measureTraffic() {
  const files=await deploy();
  const url=cluster.urls[node];
  for (const route of Object.keys(hosts)) {
    const warm=await probe(url,false,route,-1,performance.now());
    assert.equal(warm.status,200,JSON.stringify(warm));
    assert.ok(warm.matched);
  }
  await observer.quiet(cluster,'before-traffic');
  const result=await traffic(url,emit);
  save('traffic.json',JSON.stringify(result)+'\n');
  const stats=summarize(result.rows);
  const held=(await cluster.state(node)).durableShards.held.count;
  emit('traffic',{elapsed:result.elapsed,held,...stats});
  const trace=await relayTrace();
  save('store.json',JSON.stringify(trace)+'\n');
  const selected=trace.filter(r=>r.at>=result.at && r.at<result.at+300000);
  const gets=selected.filter(r=>r.from==='node' && r.method==='GET' && r.type==='modules');
  const waits=selected.map(r=>r.wait).filter(Number.isFinite).toSorted((a,b)=>a-b);
  emit('relay',{requests:selected.length,filesRead:gets.length,failed:selected.filter(r=>r.failed).length,
    errors5xx:selected.filter(r=>r.status>=500).length,addedMin:waits[0],addedMedian:waits[Math.floor(waits.length/2)]});
  assert.ok(selected.every(r => r.delay===latency));
  assert.ok(waits[0]>=latency && gets.length>=count);
  const {keys}=await fixtureStore(cluster,'list','tenants/alfa/');
  assert.deepEqual(keys.filter(k=>/^tenants\/alfa\/modules\/[a-f0-9]{64}$/.test(k)).sort(),files);
  assert.equal(stats.hostname.bad+stats.path.bad,0);
}

let observing = false, counted = false;
emit('start',{mode,source,latency,deployDelay,count,project:cluster.project});
try {
  await cluster.start();
  emit('build',await cluster.verifyImages(source));
  const info=await cluster.compose(['exec','-T','storage','sh','-ec',
    'nproc; cat /sys/fs/cgroup/cpu.max; grep ^Cpus_allowed_list: /proc/self/status']);
  emit('store',{source,info});
  observer.start(await container('storage'));
  observing=true;
  if (wide) await measureTool();
  else if (trial) await measureDeployment();
  else await measureTraffic();
} finally {
  try {
    if (cluster.started) {
      await closeAndCount();
      counted = true;
    }
  } finally {
    try { if (observing) observer.finish(); }
    finally {
      if (!cluster.started || counted) await cluster.close();
      else emit('retained',{project:cluster.project});
    }
  }
}
emit('complete',{latency,count});
