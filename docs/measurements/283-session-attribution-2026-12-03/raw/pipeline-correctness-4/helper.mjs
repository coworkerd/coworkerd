import {setTimeout as delay} from 'node:timers/promises';
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {mkdir,mkdtemp,readFile,writeFile,open,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {Cluster,json,request} from '/runner/codes/coworkerd-283-after/tests/cluster/cluster.mjs';
const [state]=process.argv.slice(2);
const inputs=JSON.parse(await readFile(join(state,'inputs.json'),'utf8'));
const fixture=`let calls=0, instance; export default { async fetch(request) {
 instance ??= crypto.randomUUID(); const id=request.headers.get('x-pipeline-id');
 const body=await request.text(); ++calls;
 if(id) console.log(JSON.stringify({marker:'pipeline-handler',id,instance,calls,body}));
 return Response.json({id,instance,calls,body});
}};`;
async function exportCommand(cluster,args,path) {
 const file=await open(path,'wx');try{await new Promise((resolve,reject)=>{
  const p=spawn('docker',cluster.composeArgs(args),{cwd:cluster.directory,env:cluster.env,stdio:['ignore',file.fd,file.fd]});
  p.on('error',reject);p.on('close',code=>code===0?resolve():reject(new Error('export '+code)));
 });}finally{await file.close();}
}
for(const side of ['baseline','candidate']){
 const dir=join(state,side);await mkdir(dir);const markers=join(dir,'diagnostics');await mkdir(markers);
 await writeFile(join(markers,'enable'),'');await writeFile(join(markers,'wire'),'');
 const input=inputs[side];const records=[];
 const cluster=new Cluster(await mkdtemp(join(tmpdir(),'cow283-pipeline-proof-')),input.kernel,AbortSignal.timeout(180000),{
  binariesDirectory:input.bin,productRoot:input.checkout,singleNode:true,ordinaryJoinGateNode:'node-1',ordinaryTestBinary:inputs.testKernel,
  nodeEnvironment:()=>({COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST:'1'}),nodeVolumes:()=>[markers+':/diagnostics:ro'],
  nodeComposeResources:{cpuset:'0-5',cpus:6,mem_limit:4*1024**3,memswap_limit:4*1024**3,shm_size:512*1024**2},
  configureNode:()=>({ingressPlacement:true,loadCheck:false,processPool:{count:1,ordinaryCopyLingerMs:10000},quarantineProcesses:0,durableObjects:{processes:0},sandbox:{mode:'off'},initialPlacementHops:1,placement:{homeProbability:1}})
 });
 async function call(id,options={}){
  const before=await cluster.state('node-1');const response=await fetch(cluster.urls['node-1']+'/pipeline-proof/probe',{
   ...options,headers:{'x-pipeline-id':id,...options.headers},signal:AbortSignal.timeout(15000)});
  const result={status:response.status,text:await response.text()};
  const after=await cluster.state('node-1');records.push({id,before,result,after});return result;
 }
 try{
  await cluster.start();const tenant=await cluster.tenant('pipeline-proof');await cluster.deploy(tenant,'probe',fixture);
  let warm=json(await call('warm'),200,'warm');assert.equal(warm.id,'warm');
  const counters=new Map([[warm.instance,warm.calls]]);
  const gate=join(cluster.ordinaryJoinGate,'hold');
  await writeFile(gate+'.shared-fence','');
  try{
   const accepted=json(await call('fenced-reselected'),200,'confirmed fenced reselection');
   const row=records.at(-1),old=new Set(row.before.executions.map(x=>x.invocationId));
   const added=row.after.executions.filter(x=>!old.has(x.invocationId));assert.equal(added.length,1);
   assert.deepEqual(added[0].openAttempts.map(x=>[x.outcome,x.refusal??null]),[['refused','fenced'],['prepared',null]]);
   assert.notEqual(accepted.instance,warm.instance);assert.equal(accepted.calls,(counters.get(accepted.instance)??0)+1);counters.set(accepted.instance,accepted.calls);warm=accepted;
  }finally{await rm(gate+'.shared-fence',{force:true});}
  for(const resource of ['descriptors','memory']){
   await writeFile(gate+'.'+resource,'');
   try{
    const outer=json(await call('refused-'+resource),503,'native refusal');
    assert.equal(outer.code,'PLACEMENT_EXHAUSTED');assert.equal(outer.dispatched,false);assert.equal(outer.attempts.length,1);
    assert.equal(outer.attempts[0].nodeId,'node-1');const denied=outer.attempts[0].failure;
    assert.equal(denied.code,'OVERLOADED');assert.equal(denied.reason,'ordinary admission resource unavailable: '+resource);
    assert.equal(denied.dispatched,false);assert.equal(denied.retryable,true);
    const row=records.at(-1);const old=new Set(row.before.executions.map(x=>x.invocationId));
    const added=row.after.executions.filter(x=>!old.has(x.invocationId));assert.equal(added.length,1);
    assert.equal(added[0].dispatched,false);assert.ok(added[0].openAttempts.some(x=>x.outcome==='refused'&&x.refusal==='capacity'));
   }finally{await rm(gate+'.'+resource,{force:true});}
   await cluster.compose(['exec','-T','node-1','test','!','-e','/tmp/cluster-test-ordinary-join/hold.'+resource]);
   // Let the already-started drain/registration decision settle after gate removal.
   await delay(1000);
   const resumed=json(await call('after-'+resource),200,'handler after refusal');
   assert.equal(resumed.calls,(counters.get(resumed.instance)??0)+1);counters.set(resumed.instance,resumed.calls);warm=resumed;
  }
  const body=json(await call('body-preserved',{method:'POST',body:'not-empty'}),200,'body-bearing original path');
  assert.equal(body.body,'not-empty');assert.equal(body.calls,(counters.get(body.instance)??0)+1);
 }finally{
  await writeFile(join(dir,'records.json'),JSON.stringify(records,null,2));
  try{
   await exportCommand(cluster,['logs','--no-color'],join(dir,'cluster.log'));
   await cluster.compose(['cp','node-1:/var/lib/coworkerd/logs',join(dir,'child-logs')]);
   const files=(await cluster.compose(['exec','-T','node-1','sh','-c','printf "%s\\n" /dev/shm/cow283-*.bin'])).split('\n');
   await mkdir(join(dir,'wire-and-stages'));
   for(const path of files){assert.match(path,/^\/dev\/shm\/cow283-(stage|wire)-[0-9-]+\.bin$/);await exportCommand(cluster,['exec','-T','node-1','cat',path],join(dir,'wire-and-stages',path.split('/').at(-1)));}
  }finally{await cluster.close();}
 }
 const lines=(await readFile(join(dir,'child-logs/workerd.log'),'utf8')).split('\n');
 const handlers=lines.filter(x=>x.startsWith('{')).map(x=>{try{return JSON.parse(x);}catch{return null;}}).filter(x=>x?.marker==='pipeline-handler');
 const successful=records.filter(x=>x.result.status===200).map(x=>JSON.parse(x.result.text));
 assert.deepEqual(handlers.map(x=>x.id).sort(),successful.map(x=>x.id).sort(),'every success enters once and every refused identity enters zero times');
 for(const row of successful){const found=handlers.filter(x=>x.id===row.id);assert.equal(found.length,1);assert.deepEqual(found[0],{marker:'pipeline-handler',...row});}
 const final=records.at(-1).after.processes.entries.find(x=>x.processClass==='ordinary');assert.equal(final.output.droppedLines,0);
 await writeFile(join(dir,'handlers.json'),JSON.stringify(handlers,null,2));
 await writeFile(join(dir,'success.json'),JSON.stringify({guardsPassed:true,calls:records.length,handlerEntries:handlers.length}));
 console.log(side,'refusal/reselection/body guards passed');
}
