import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { request, waitForDurableMembership } from '../cluster.mjs';
import { place } from '../faults/takeover-live.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { waitForPartners } from './partners.mjs';
import { advanced, candidate, compacted, diff, each, names, release, removals, requireSeed,
  rounds, verifyRows, view } from './proof.mjs';

export async function deploy(cluster) {
  await waitForDurableMembership(cluster);
  const tenant = await cluster.tenant('rollback');
  const {database,change} = await cluster.api(tenant.path+'/databases/records',
    {method:'POST',token:tenant.token});
  await cluster.waitForChange(tenant.path,change);
  const source = await readFile(new URL('worker.mjs',import.meta.url),'utf8');
  const deployment = await cluster.deploy(tenant,'probe',source,{wrangler:{
    migrations:[{tag:'v1',new_sqlite_classes:['Ledger']}],
    durable_objects:{bindings:[{name:'ROOT',class_name:'Ledger'}]},
    d1_databases:[{binding:'DB',database_name:'records'}],
  }});
  await cluster.waitForChange(tenant.path,deployment);
  const space = await cluster.api(tenant.path+'/workers/probe/namespaces/Ledger',{token:tenant.token});
  const locate = (registration,name) => {
    const {namespaceId,object,order,shard} = place(registration,name,cluster.nodes);
    return {namespaceId,object,order,shard,name};
  };
  const d1 = locate(database,'database');
  const other = cluster.nodes.filter(n=>n!==d1.order[0]);
  function home(root,node) {
    for (let i=0;i<1024;i++) {
      const db=locate(space,root+'-'+i);
      if (db.order[0]===node) return db;
    }
    assert.fail('no object for '+node);
  }
  const plain=home('plain',other[0]),parent=home('parent',other[1]);
  return {plain,parent,child:parent,d1};
}

export async function measure(cluster,{emit,save,fail,smoke}) {
  const db=await deploy(cluster);
  const prefixes=each(n=>'do/'+db[n].namespaceId+'/objects/'+db[n].object+
    (n==='child'?'/00000001/':'/00000000/'));
  assert.equal(new Set(Object.values(prefixes)).size,names.length);
  await save('placements',{db,prefixes});
  emit('initial-owners',each(n=>db[n].order[0]));
  const expected=each(()=>[]);
  const total=smoke?2:rounds;
  let checkpoint=0, previous, failedRecovery=false;

  async function list(label) {
    const {keys}=await fixtureStore(cluster,'list');
    assert.equal(new Set(keys).size,keys.length,'duplicate bucket key');
    const auditEnd=await cluster.readAudit();
    const state=view(keys,prefixes);
    const point={label,at:Date.now(),keys,auditEnd,versions:{...cluster.versions}};
    const report={label,keys:keys.length,files:each(n=>{
      const s=state[n];
      return [s.small.length,s.merged.length,s.snapshots.length,s.end];
    })};
    if (previous) {
      const changes=diff(previous.keys,keys);
      const lost=removals(previous.keys,keys,cluster.deletes,prefixes);
      Object.assign(point,{changes,lost});
      Object.assign(report,{added:changes.added.length,removed:changes.removed.length,
        removedFiles:each(n=>lost.filter(e=>e.name===n).length)});
    }
    await save('bucket-'+String(++checkpoint).padStart(2,'0')+'-'+label,point);
    emit('list',report);
    previous=point;
    return {keys,state};
  }

  async function owner(n) {
    const prefix='do/'+db[n].namespaceId+'/shards/'+db[n].shard+'/terms/';
    const {records}=await fixtureStore(cluster,'chains',prefix);
    const highest=Object.keys(records).filter(k=>/\/terms\/[0-9a-f]{8}$/.test(k)).sort().at(-1);
    if (!highest || records[highest+'.end']) return;
    const node=records[highest]?.nodeId;
    if (!node) return;
    assert.ok(cluster.nodes.includes(node));
    return node;
  }

  async function call(phase,node,n,row) {
    const path='/rollback/probe?db='+n+'&name='+db[n].name;
    const options={timeout:75000,...(row&&{method:'POST',body:row})};
    const reply=await request(cluster.urls[node],path,options);
    if (reply.status===200) return JSON.parse(reply.text);
    const refusal={phase,node,version:cluster.versions[node],db:n,write:row?.n,
      status:reply.status,body:reply.text.slice(0,700)};
    await fail('request',refusal);
    if (reply.status===503 && !failedRecovery) {
      failedRecovery=true;
      const serving=await owner(n);
      const restart=serving??node;
      emit('before-normal-stop',{...refusal,serving,restart,versions:cluster.versions});
      await list('before-503-stop');
      await cluster.roll(restart,cluster.versions[restart]);
      const read=await request(cluster.urls[node],path,{timeout:75000});
      emit('after-normal-stop',{node,serving,restart,db:n,status:read.status,
        error:read.status===200?undefined:read.text.slice(0,700)});
      await list('after-503-stop');
      if (read.status===200) {
        const rows=JSON.parse(read.text);
        await save('after-503-rows',rows);
        const found=row && rows.at(-1)?.n===row.n;
        verifyRows(n,found?[...expected[n],row]:expected[n],rows);
        emit('503-readback',{db:n,rows:rows.length,uncertainWriteStored:found});
        if (!row) return rows; // The incident still fails the run. Never retry a write.
      }
    }
    throw Error('unsuccessful request '+phase+' '+node+' '+n+' HTTP '+reply.status);
  }

  async function compare(label) {
    const owners={};
    for(const n of names) {
      for (const node of cluster.nodes) {
        const rows=await call(label,node,n);
        await save('read-'+label+'-'+node+'-'+n,rows);
        verifyRows(n,expected[n],rows);
      }
      owners[n]=await owner(n);
    }
    emit('verified',{label,owners,rows:each(n=>expected[n].length),versions:cluster.versions});
  }

  async function roll(label,tag) {
    await list(label+'-before');
    for (const node of cluster.nodes) {
      await cluster.roll(node,tag,label+'-'+node);
      await compare(label+'-'+node);
      await list(label+'-'+node);
      await waitForPartners(cluster,label+'-'+node+'-readback',emit);
    }
  }

  async function waitFor(label, predicate, ms, initial=0, keepOpen=false) {
    const until=Date.now()+ms;
    let nextRead=Date.now()+25000;
    if(initial) await delay(initial);
    for (;;) {
      const {keys}=await fixtureStore(cluster,'list','do/');
      const state=view(keys,prefixes);
      if(predicate(state)) return state;
      if (Date.now()>=until) {
        await save('timeout-'+label,{state,keys});
        assert.fail('no publication by deadline for '+label);
      }
      if(keepOpen && Date.now()>=nextRead) {
        for(const n of names) verifyRows(n,expected[n],await call(label,'node-1',n));
        nextRead=Date.now()+25000;
      }
      await delay(keepOpen?4000:1500);
    }
  }

  async function publish(label,count,prior) {
    for(let i=1;i<=count;i++) {
      const start=Date.now();
      for(const n of names) {
        const node=cluster.nodes[(i-1)%3];
        const row={n:expected[n].length+1,value:n+'-'+randomUUID()};
        const ack=await call(label+'-'+i,node,n,row);
        assert.deepEqual(ack,row,n+' write acknowledgement');
        expected[n].push(row);
        emit('ack',{label,node,db:n,...row});
      }
      const next=await waitFor(label+'-'+i,s=>advanced(prior,s),105000,
        Math.max(0,23500-(Date.now()-start)));
      emit('published',{label,i,elapsedMs:Date.now()-start,files:each(n=>next[n].small
        .filter(f=>f.b>prior[n].end).map(f=>f.file))});
      prior=next;
    }
    return prior;
  }

  const empty=await list('initial');
  for(const n of names) assert.equal(empty.state[n].end,0);
  const oldState=await publish('release',total,empty.state);
  requireSeed(oldState,total);
  await compare('seed');
  const seeded=await list('seeded');
  requireSeed(seeded.state,total);
  await roll('upgrade',candidate);
  if (!smoke) {
    const hasImages=s=>names.every(n=>compacted(seeded.state,s)[n].snapshot);
    await waitFor('snapshots',hasImages,180000,0,true);
    await compare('snapshots');
    const images=await list('snapshots');
    // Give the normal five-minute idle turn at least three separate logs to merge.
    await publish('suffix',3,images.state);
    const hasBoth=s=>names.every(n=>compacted(seeded.state,s)[n].snapshot && compacted(seeded.state,s)[n].merge);
    await waitFor('merges',hasBoth,435000,0,true);
    await compare('compacted');
    const verified=await list('compacted');
    assert.ok(hasBoth(verified.state));
    emit('both',compacted(seeded.state,verified.state));
  }
  const beforeBack=await list('before-back');
  await roll('downgrade',release);
  await compare('old-open');
  const beforeWrite=await list('old-open');
  await publish('back-write',1,beforeWrite.state);
  await compare('old-write');
  await list('old-write');
  // Observe the first interval and, on a real run, a full idle cleanup period.
  await delay(35000);
  if (!smoke) {
    await compare('old-interval');
    await list('old-interval');
    for (let i=0;i<12;i++) {
      await delay(25000);
      for (const n of names) verifyRows(n,expected[n],await call('old-idle','node-1',n));
    }
  }
  await compare('old-sweep');
  const afterBack=await list('old-sweep');
  const removed=removals(beforeBack.keys,afterBack.keys,cluster.deletes,prefixes);
  await save('rollback-removed',removed);
  for(const n of names) {
    const lost=removed.filter(f=>f.name===n);
    emit('removed',{db:n,count:lost.length,published:lost.filter(f=>f.kind).length,
      old:lost.filter(f=>f.replies.some(x=>x.version===release)).length,
      bySnapshot:lost.filter(f=>f.covers.some(x=>x.startsWith('snapshot-'))).length,
      byMerge:lost.filter(f=>f.covers.some(x=>x.startsWith('log1-'))).length});
  }
  await roll('reupgrade',candidate);
  await compare('final');
  await list('final');
  await save('expected',expected);
  emit('contents-verified',{smoke,rows:each(n=>expected[n].length)});
}
