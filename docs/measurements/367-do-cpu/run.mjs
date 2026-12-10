import assert from 'node:assert/strict';
import {mkdir,mkdtemp,readFile,writeFile,appendFile} from 'node:fs/promises';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {pathToFileURL} from 'node:url';
import {setTimeout as delay} from 'node:timers/promises';
const [root,out,mode='pilot']=process.argv.slice(2);
const {Cluster,request}=await import(pathToFileURL(join(root,'tests/cluster/cluster.mjs')));
const release=join(out,'release/coworkerd-0.6.3-linux-arm64');
process.env.COWORKERD_CLUSTER_RELEASE_IMAGE='coworkerd:0.6.3';
const work=join(out,mode+'-'+Date.now());await mkdir(work,{recursive:true});
const record=async x=>appendFile(join(work,'events.jsonl'),JSON.stringify(x)+'\n');
const cluster=new Cluster(await mkdtemp(join(tmpdir(),'cow-b-do-cpu-')),join(release,'bin'),AbortSignal.timeout(600000),{
  singleNode:true,productRoot:root,useComposeNodeConfig:true,
  nodeComposeResources:{cpus:2,cpuset:'0-1',mem_limit:4*1024**3,memswap_limit:4*1024**3},
});
const fixture=`import { DurableObject } from 'cloudflare:workers';
export class Constant extends DurableObject { value() { return 'ok'; } }
export default { async fetch(request, env) {
  if(new URL(request.url).pathname.endsWith('/rpc')) return new Response(await env.OBJECT.getByName('stable').value());
  return new Response('ok');
} };`;
try {
  await cluster.start();
  await record({type:'setup',image:cluster.releaseImage,project:cluster.project,source:JSON.parse(await readFile(join(out,'release/coworkerd-0.6.3-linux-arm64.json'),'utf8')),fixture,resources:cluster.nodeComposeResources});
  const tenant=await cluster.tenant('do-cpu');
  await cluster.deploy(tenant,'probe',fixture,{wrangler:{migrations:[{tag:'v1',new_sqlite_classes:['Constant']}],durable_objects:{bindings:[{name:'OBJECT',class_name:'Constant'}]}}});
  assert.deepEqual(await request(cluster.urls['node-1'],'/do-cpu/probe/rpc'),{status:200,text:'ok'});
  const before=await cluster.state('node-1');await writeFile(join(work,'state-before.json'),JSON.stringify(before,null,2));
  const entries=before.processes.entries.filter(x=>x.pid>0);
  const pids={node:before.server.pid};for(const e of entries)pids[e.processClass+'-'+e.processId]=e.pid;
  const container=await cluster.compose(['ps','-q','node-1']);
  await record({type:'identities',pids,container,entries:entries.map(({processId,processClass,pid,generation,binarySha256})=>({processId,processClass,pid,generation,binarySha256}))});
  const clientImage='node:22-trixie';
  let ordinaryRequests=0,durableRequests=0;
  async function measure(route,label,extra={}) {
    const options={mode:route,pids,count:mode.startsWith('pilot')?1000:10000,...extra};
    const cgroupBefore=await cluster.compose(['exec','-T','node-1','cat','/sys/fs/cgroup/cpu.stat']);
    const output=await cluster.command('docker',['run','--rm','--pull=never','--network',cluster.project+'_frontend','--pid','container:'+container,
      '--cpuset-cpus=2-3','--cpus=2','--memory=1g','--mount','type=bind,src='+join(out,'client.mjs')+',dst=/client.mjs,readonly',clientImage,
      'node','/client.mjs','http://node-1:8930/do-cpu/probe/'+(route==='idle'?'plain':route),JSON.stringify(options)],{timeout:120000});
    const value=JSON.parse(output);
    value.cgroupBefore=cgroupBefore;value.cgroupAfter=await cluster.compose(['exec','-T','node-1','cat','/sys/fs/cgroup/cpu.stat']);
    await writeFile(join(work,label+'.json'),JSON.stringify(value,null,2));
    assert.equal(value.newConnections,0);await record({type:'window',label,...value,samples:undefined});
    if(route!=='idle') {ordinaryRequests+=value.count+(options.warm??200);if(route==='rpc')durableRequests+=value.count+(options.warm??200);}
    console.log(label,value.count,value.p50,value.cpu);
    return value;
  }
  await measure('idle','idle-before',{idleMs:3000});
  for(const [i,route] of ['plain','rpc','rpc','plain'].entries()) await measure(route,`${i+1}-${route}`);
  await measure('idle','idle-after',{idleMs:3000});
  if(mode==='profile') {
    const selected=[pids.node,...entries.filter(x=>['ordinary','durable'].includes(x.processClass)).map(x=>x.pid)];
    for(const route of ['plain','rpc']) {
      const directory=join(work,'profile-'+route);await mkdir(directory);
      const args=['run','--rm','--name','cow-b-367-profiler-'+route,'--cap-add=PERFMON','--cap-add=SYS_PTRACE','--security-opt=seccomp=unconfined',
        '--pid=container:'+container,'--cpuset-cpus=4-5','--cpus=2','--memory=1g',
        '--mount','type=bind,src='+directory+',dst=/profiles','cow-b/283-profiler','sh','-ec',
        'perf record -e cpu-clock -F 199 --call-graph dwarf,16384 -p "$1" -o /tmp/cpu.data -- sleep 25; '+
        'perf report --stdio --no-children --symfs /proc/"$2"/root -i /tmp/cpu.data --sort pid,comm,dso,symbol > /profiles/report.txt; '+
        'perf script --symfs /proc/"$2"/root -i /tmp/cpu.data > /profiles/stacks.txt; '+
        'perf buildid-list -i /tmp/cpu.data > /profiles/buildids.txt; cp /tmp/cpu.data /profiles/cpu.data',
        'profile',selected.join(','),String(pids.node)];
      const profiling=cluster.command('docker',args,{timeout:90000}).then(text=>({exit:0,text}),e=>({exit:1,error:String(e)}));
      await delay(1000);
      await measure(route,'profile-'+route,{durationMs:20000});
      const result=await profiling;await record({type:'profile-result',route,...result});assert.equal(result.exit,0,JSON.stringify(result));
    }
  }
  const after=await cluster.state('node-1');
  await writeFile(join(work,'state-after.json'),JSON.stringify(after,null,2));
  for(const e of entries){const a=after.processes.entries.find(x=>x.processId===e.processId);assert.equal(a.pid,e.pid);assert.equal(a.generation,e.generation);}
  const total=(s,role)=>s.processes.entries.filter(x=>x.processClass===role).reduce((n,x)=>n+x.dispatchedCount,0);
  const counts={ordinary:total(after,'ordinary')-total(before,'ordinary'),durable:total(after,'durable')-total(before,'durable'),ordinaryRequests,durableRequests};
  await record({type:'dispatch-counts',...counts});
  assert.equal(counts.ordinary,ordinaryRequests);assert.equal(counts.durable,durableRequests);
  await record({type:'complete',at:new Date().toISOString()});
} catch(e) {await record({type:'failure',error:e.stack});await cluster.diagnostics('do-cpu',e);throw e;}
finally {await cluster.close();console.log('Evidence',work);}
