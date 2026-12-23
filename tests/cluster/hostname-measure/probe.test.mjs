import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { once } from 'node:events';
import test from 'node:test';
import { claimed, hosts, path, probe, summarize } from './probe.mjs';

test('same path, different host and preserve HTTP refusal details',async t=>{
  const server=createServer((req,res)=>{
    assert.equal(req.url,path);
    if (req.headers.host===claimed) {
      res.writeHead(503,{'Retry-After':'1'}).end(JSON.stringify({code:'STORAGE_UNAVAILABLE',retryable:true}));
    } else {
      assert.equal(req.headers.host,'localhost');
      res.end('alfa/probe:v1');
    }
  }).listen(0,'127.0.0.1');
  t.after(()=>server.close());
  await once(server,'listening');
  const url='http://127.0.0.1:'+server.address().port;
  const rows=await Promise.all(Object.keys(hosts).map(route=>probe(url,false,route,0,performance.now())));
  assert.equal(rows[0].retryAfter,'1');
  assert.equal(summarize(rows,1).hostname.replies['503/STORAGE_UNAVAILABLE/true'],1);
  assert.ok(rows[1].matched);
});

test('count by send time, including a second boundary and either arm',()=>{
  const rows=[{route:'hostname',sent:999.9,index:0,status:503,elapsed:20},
    {route:'hostname',sent:1000,index:1,status:503},
    {route:'path',sent:999.99,index:0,status:200,matched:false},
    {route:'path',sent:1001,index:1,status:503}];
  const result=summarize(rows,2);
  assert.deepEqual(result.hostname.bySecond,{0:1,1:1});
  assert.deepEqual(result.path.bySecond,{1:1});
  assert.equal(result.path.bad,1);
  assert.throws(()=>summarize(rows.slice(1),2));
  rows[3].index=0;
  assert.throws(()=>summarize(rows,2));
});
