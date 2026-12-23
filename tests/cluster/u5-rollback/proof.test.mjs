import assert from 'node:assert/strict';
import { readFile, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { advanced, candidate, compacted, diff, each, names, release, removals, requireSeed,
  rounds, verifyRows, view } from './proof.mjs';
import { RollingCluster } from './versions.mjs';
import { releaseSummary } from './logs.mjs';
import { holdMs, holdState, reasons } from './hold.mjs';
import { allowed, Continuity, currentMembership, sample, checkViews, checkTerms, waitForPartners } from './partners.mjs';

const hex=n=>n.toString(16).padStart(16,'0');
const small=n=>'log0-'+hex(n)+'-'+hex(n)+'-00000001.ltx';
const merge=(a,b)=>'log1-'+hex(a)+'-'+hex(b)+'-00000002.ltx';
const snapshot=n=>'snapshot-'+hex(n)+'-00000002.ltx';
const dirs=each(n=>'do/'+n+'/');
const all=files=>names.flatMap(n=>files.map(f=>dirs[n]+f));
const seed=all(Array.from({length:rounds},(_,i)=>small(i+1)));
const read=keys=>view(keys,dirs);
const old=read(seed);
test('one independent contiguous history per prefix',()=>{
  requireSeed(old);
  assert.throws(()=>requireSeed(read(seed.slice(1))),/too few/);
  assert.throws(()=>requireSeed(read([seed[1],...seed.slice(1)])),/too few/);
  assert.throws(()=>requireSeed(read([...seed.slice(1),dirs.plain+small(rounds+1)])),/gap/);
  assert.throws(()=>read([dirs.d1+'log0-no.ltx']),/malformed/);
});

test('a new file must advance every small-log end',()=>{
  assert.equal(advanced(old,read([...seed,...all([small(rounds+1)])])),true);
  assert.equal(advanced(old,read([...seed,...all([small(rounds+1)]).slice(1)])),false);
  assert.equal(advanced(old,read([...seed,...all([merge(1,rounds),snapshot(rounds)])])),false);
  assert.equal(advanced(old,read([...seed,...all([small(rounds+2)])])),false);
});

test('each history needs its own fresh snapshot and a merge with multiple inputs',()=>{
  const keys=[...seed,...all([snapshot(rounds),small(rounds+1),small(rounds+2),merge(rounds+1,rounds+2)])];
  const now=read(keys);
  const observed=compacted(old,now);
  for(const name of names) {
    assert.equal(observed[name].snapshot,snapshot(rounds));
    assert.equal(observed[name].merge,merge(rounds+1,rounds+2));
    assert.equal(compacted(now,now)[name].merge,undefined);
    assert.equal(compacted(now,now)[name].snapshot,undefined);
  }
  assert.equal(compacted(old,read(keys.filter(k=>k!==dirs.child+small(rounds+1)))).child.merge,undefined);
  assert.equal(compacted(old,read(keys.filter(k=>k!==dirs.d1+snapshot(rounds)))).d1.snapshot,undefined);
});

test('a sparse pair of small logs cannot prove a longer merge',()=>{
  const sparse=read([...seed,...all([snapshot(rounds),small(rounds+1),small(rounds+3),
    merge(rounds+1,rounds+3)])]);
  assert.equal(compacted(old,sparse).parent.merge,undefined);
});

test('separate disappearance, acknowledged deletes, failed requests and multipart aborts',()=>{
  const victim=dirs.plain+small(1), unknown=dirs.child+small(2), d1=dirs.d1+small(2);
  const before=[...seed,...all([merge(1,3),snapshot(4)])];
  const after=before.filter(k=>k!==victim && k!==unknown);
  const attempt={key:victim,version:release,node:'node-1',at:80,status:204};
  const lost=removals(before,after,[attempt,{...attempt,key:unknown,status:503},
    {...attempt,key:unknown,multipart:true},{...attempt,key:d1}],dirs);
  assert.deepEqual(lost.map(row=>row.key),[victim,unknown]);
  assert.deepEqual(lost[0].covers,[merge(1,3),snapshot(4)]);
  assert.equal(lost[0].replies[0].version,release);
  assert.deepEqual(lost[1].replies,[]);
  assert.deepEqual(diff([victim],[d1]),{added:[d1],removed:[victim]});
});

test('one image changes at a time, names and control plane are stable',async()=>{
  const dir=await mkdtemp(join(tmpdir(),'u5-test-'));
  try {
    const c=new RollingCluster(dir,{kernel:dir,old:dir});
    const initial=await config();
    async function config(){await c.configuration();return JSON.parse(await readFile(c.overlay)).services;}
    c.versions['node-2']=candidate;
    const revised=await config();
    assert.equal(revised['node-2'].image,c.image);
    assert.equal(revised['node-1'].image,c.oldImage);
    assert.equal(revised.apiserver.image,c.oldImage);
    assert.deepEqual(revised['u5-audit'].networks.backend.aliases,c.nodes.map(n=>'u5-'+n));
    assert.deepEqual(Object.keys(initial).filter(k=>initial[k].image!==revised[k].image),['node-2']);
    c.versions['node-2']=release;
    assert.deepEqual(await config(),initial);
  } finally {await rm(dir,{recursive:true,force:true});}
});

test('the Worker writes four independent SQLite histories and rejects mutations',async()=>{
  const files=[];
  function database(){
    const db=new DatabaseSync(':memory:');
    files.push(db);
    const prepare=(sql,params=[])=>({
      bind:(...args)=>prepare(sql,args),
      run:()=>db.prepare(sql).run(...params),
      all:()=>({results:db.prepare(sql).all(...params)}),
      first:()=>db.prepare(sql).get(...params),
    });
    return {sql:{exec(sql,...args){
      const stmt=db.prepare(sql);
      if(!stmt.columns().length) stmt.run(...args);
      return {one:()=>stmt.get(...args),toArray:()=>stmt.all(...args)};
    }},transactionSync:fn=>fn(),sync:async()=>{},prepare,batch:arr=>arr.map(q=>q.run())};
  }
  try {
    const source=(await readFile(new URL('./worker.mjs',import.meta.url),'utf8')).replace(
      "import { DurableObject } from 'cloudflare:workers';",'class DurableObject {constructor(ctx){this.ctx=ctx;}}');
    const mod=await import('data:text/javascript;base64,'+Buffer.from(source).toString('base64'));
    const child=new mod.Child({storage:database()});
    const roots={plain:new mod.Ledger({storage:database()}),
      parent:new mod.Ledger({storage:database(),exports:mod,facets:{get:()=>child}})};
    const env={ROOT:{getByName:n=>roots[n]},DB:database()};
    for(const name of names) {
      const url='https://example.invalid/?db='+name+'&name='+(name==='child'?'parent':name);
      const rows=Array.from({length:3},(_,i)=>({n:i+1,value:name+'-'+i}));
      for(const row of rows) {
        const res=await mod.default.fetch(new Request(url,{method:'POST',body:JSON.stringify(row)}),env);
        assert.deepEqual(await res.json(),row);
      }
      const result=await (await mod.default.fetch(new Request(url),env)).json();
      verifyRows(name,rows,result);
      assert.throws(()=>verifyRows(name,rows,result.slice(1)));
      assert.throws(()=>verifyRows(name,rows,result.toReversed()));
      result[1].value+='X';
      assert.throws(()=>verifyRows(name,rows,result));
    }
  } finally { for(const db of files)db.close(); }
});


function live() {
  const nodes=['node-1','node-2','node-3'];
  const namespaceId='b'.repeat(64);
  const members=nodes.map(nodeId=>({nodeId,epoch:'1',durableProcesses:1,state:'active'}));
  const views=Object.fromEntries(nodes.map(node=>[node,sample({
    membership:{members,epoch:'1',instance:node,leaseStatus:'active',selfExpired:false},
    durableShards:{held:{count:0,namespaces:{}}},durableLog:{data:{shortfalls:[]}},
  })]));
  views['node-1'].held={count:1,namespaces:{[namespaceId]:{
    count:1,shards:[{shard:5,epoch:'2',nodeEpoch:'1'}],
  }}};
  const key='do/'+namespaceId+'/shards/5/terms/00000002';
  const record={nodeId:'node-1',nodeEpoch:'1',instance:'node-1',partners:[]};
  return {nodes,views,key,record,namespaceId};
}

test('an unreadable node, missing array or stale membership never admits a stop', async()=>{
  const {nodes,views}=live();
  assert.deepEqual(checkViews(views,nodes).counts,{'node-1':1,'node-2':0,'node-3':0});
  for (const missing of [undefined,null,{},'']) {
    views['node-2'].shortfalls=missing;
    assert.throws(()=>checkViews(views,nodes),/missing durableLog.data.shortfalls/);
  }
  views['node-2'].shortfalls=[];
  assert.equal(currentMembership(views,nodes),true);
  views['node-1'].members[1].epoch='33';
  assert.equal(currentMembership(views,nodes),false);
  assert.throws(()=>checkViews(views,nodes),/peer generation/);
  await assert.rejects(waitForPartners({nodes,state:async()=>{throw Error('unreadable');}},
    'test',()=>{}),/unreadable/);
});

test('cross-check the partnerless shard with the installed term and the right owner',()=>{
  const {nodes,views,namespaceId,key,record}=live();
  const records={[key]:record};
  assert.throws(()=>checkTerms(checkViews(views,nodes),records),/missing from shortfalls/);
  views['node-1'].shortfalls=[{namespaceId,shard:5,openTerm:'2',recordedPartners:0,defaultPartners:2}];
  assert.equal(checkTerms(checkViews(views,nodes),records)[0].partners.length,0);
  record.partners=['node-2','node-3'];
  assert.throws(()=>checkTerms(checkViews(views,nodes),records),/disagrees/);
  assert.equal(checkTerms(checkViews(views,nodes),{...records,[key+'.end']:{}}),undefined);
  views['node-1'].shortfalls=[];
  assert.equal(checkTerms(checkViews(views,nodes),records)[0].partners.length,2);
});


test('restart the full minute after a disconnect, changed generation or observation gap',()=>{
  const clock=new Continuity();
  for(let ms=0;ms<=60000;ms+=1000) assert.equal(clock.observe(ms,'v1').onlineMs,ms);
  assert.equal(clock.observe(61000,false).onlineMs,0);
  assert.equal(clock.observe(62000,'v1').onlineMs,0);
  assert.equal(clock.observe(63000,'v1').onlineMs,1000);
  assert.equal(clock.observe(64000,'v2').onlineMs,0);
  assert.equal(clock.observe(68000,'v2').onlineMs,0);
});

test('read a stop report once, excluding exit summaries, and preserve missing fields',()=>{
  const node='node-1';
  const event={event:'shards-released',nodeId:node,
    durableObjects:{shards:3,release:{written:2,failed:1,elapsedMs:102}}};
  const log=e=>'2026-12-23T10:12:34Z [server-drain] '+JSON.stringify(e)+'\n';
  assert.deepEqual(releaseSummary(log(event)+log({event:'exit',nodeId:node,record:event}),node),
    {shards:3,written:2,failed:1,elapsedMs:102});
  assert.equal(releaseSummary(log(event),'node-3').missing,true);
  delete event.durableObjects.release.failed;
  assert.equal(releaseSummary(log(event),node).missing,true);
});

test('all three held shards and all shortfall arrays are needed together',()=>{
  const {nodes,views,namespaceId}=live();
  const result=checkViews(views,nodes);
  assert.equal(allowed(result,3),false);
  result.counts['node-3']=2;
  assert.equal(allowed(result,3),true);
  result.gaps.push({node:'node-3',namespaceId,shard:2,recordedPartners:1,defaultPartners:2});
  assert.equal(allowed(result,3),false);
  result.gaps[0].recordedPartners=0;
  assert.equal(allowed(result,3),false);
});

test('a full ten minutes and three empty compactionWait strings are both required',async()=>{
  const empty={a:'',b:'',c:''};
  assert.equal(holdMs,600000);
  assert.equal(holdState(empty,599999,0).ready,false);
  assert.equal(holdState(empty,600000,0).ready,true);
  const wait=holdState({...empty,b:'for node-1 (older version)'},601000,0);
  assert.equal(wait.ready,false);
  assert.equal(holdState(empty,1200999,wait.lastOld).ready,false);
  assert.equal(holdState(empty,1201000,wait.lastOld).ready,true);
  assert.equal(holdState({...empty,c:'for a current member list'},1300000,wait.lastOld).ready,false);
  assert.throws(()=>holdState({a:'',c:''},700000,0));
  await assert.rejects(reasons({nodes:['a'],versions:{a:candidate},state:async()=>({durableLog:{}})}),
    /missing compactionWait/);
});
