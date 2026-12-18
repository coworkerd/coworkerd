import { request } from 'node:http';
import { readFile } from 'node:fs/promises';
import { requestShape, hash } from './s3-request.mjs';
const {credential, ports} = JSON.parse(await readFile(process.argv[2]));
const phase = process.argv[3];
const bucket = phase === 'product-revisions' ? 'coworkerd' : 'coworkerd-318';
function responseDiagnostics(headers) {
  const requestId = headers['x-amz-request-id'];
  const cause = headers['x-rustfs-error-cause'];
  const retryAfter = headers['retry-after'];
  return {
    requestId: typeof requestId === 'string' && /^[a-fA-F0-9-]{8,64}$/.test(requestId) ? requestId : undefined,
    cause: typeof cause === 'string' && /^[a-z][a-z0-9_]{0,63}$/.test(cause) ? cause : undefined,
    retryAfter: typeof retryAfter === 'string' && /^\d{1,6}$/.test(retryAfter) ? Number(retryAfter) : undefined,
  };
}
const ask = (gateway, method, key, body, condition, query) => new Promise((resolve) => {
  const startedAtMs = Date.now();
  const finish = fields => resolve({ startedAtMs, endedAtMs: Date.now(), ...fields });
  const shape = requestShape('rustfs-' + (gateway + 1), method, key, {
    credential, body, condition, query, container: bucket,
  });
  const req = request({host:'127.0.0.1', port:ports[gateway], method, path:shape.path, headers:shape.headers,
    signal:AbortSignal.timeout(15000)}, res => {
      const data = [];
      res.on('data',part=>data.push(part));
      res.on('error',()=>finish({status:0}));
      res.on('end',()=>{const bytes=Buffer.concat(data); finish({status:res.statusCode, etag:res.headers.etag,hash:hash(bytes),
        ...responseDiagnostics(res.headers),
        ...(query && res.statusCode===200 ? {listing:bytes.toString()} : {}),
        s3Code:bytes.toString().match(/<Code>([A-Za-z][A-Za-z0-9]{0,63})<\/Code>/)?.[1]});});
    });
  req.on('error',()=>finish({status:0}));
  req.end(body);
});
if (phase === 'product-revisions') {
  const gateways = ports.map((_, index) => index);
  const prefixes = ['tenant-ids/', 'tenants/', 'cluster/changes/', 'do/'];
  const expected = /^(tenant-ids\/[^/]+|tenants\/[^/]+\/manifest\/[0-9]{20}|cluster\/changes\/[0-9a-f]{16}\/[0-9]{20}|do\/.+\/(manifest|epochs)\/[^/]+)$/;
  const sets = await Promise.all(gateways.map(async gateway => {
    const all = new Set();
    for (const prefix of prefixes) {
      const reply = await ask(gateway, 'GET', '', '', undefined, { 'list-type': '2', prefix });
      if (reply.status !== 200 || !reply.listing.includes('<IsTruncated>false</IsTruncated>')) {
        return { gateway: gateway+1, status: reply.status, complete: false };
      }
      for (const [,key] of reply.listing.matchAll(/<Key>([^<]+)<\/Key>/g)) {
        if (expected.test(key)) all.add(key);
      }
    }
    return { gateway: gateway+1, complete:true, keys:[...all].sort() };
  }));
  const keys = sets[0].keys ?? [];
  const equalListings = keys.includes('tenant-ids/cow318') &&
    keys.some(key => key.startsWith('tenants/cow318/manifest/')) &&
    sets.every(g => g.complete && JSON.stringify(g.keys) === JSON.stringify(keys));
  const records = [];
  for (const key of equalListings ? keys : []) {
    const replies = await Promise.all(gateways.map(g => ask(g, 'GET', key, '')));
    const example = replies[0];
    records.push({ keyHash:hash(key), statuses:replies.map(r => r.status),
      same:replies.every(r => r.status === 200 && r.hash === example.hash), bodyHashes:replies.map(r => r.hash) });
  }
  const equalBodies = records.length > 0 && records.every(r=>r.same);
  console.log(JSON.stringify({stage:'product-revision-readback', equalListings, equalBodies,
    counts:sets.map(g=>g.keys?.length ?? null), records}));
  process.exit(equalListings && equalBodies ? 0 : 1);
}
const checkPrior = phase.endsWith('-verify');
const mode = phase === 'baseline' || checkPrior ? phase : 'fault';
const gateways = phase === 'partition-minority' ? [3, 3, 3, 3] :
  phase === 'partition-majority' ? [0, 1, 2, 0] : [0, 1, 2, 3];
const output = x => console.log(JSON.stringify({phase, ...x}));
const prior = checkPrior ? JSON.parse(await readFile(process.argv[4])) : {};
const outcomeVerify = phase.endsWith('-outcomes-verify');
const readEvidence = (read, index) => ({
  gateway: index + 1, status: read.status, hash: read.hash, code: read.s3Code, cause: read.cause,
  requestId: read.requestId, retryAfter: read.retryAfter, startedAtMs: read.startedAtMs, endedAtMs: read.endedAtMs,
});
if (phase === 'baseline') {
  const setup = await ask(0, 'PUT', '', '');
  if (setup.status !== 200) {
    output({stage:'bucket', status:setup.status, code:setup.s3Code});
    process.exit(2);
  }
} else if (checkPrior) {
  for (const item of prior) {
    const reads = await Promise.all(ports.map((_,g) => ask(g,'GET',item.key)));
    if (outcomeVerify) {
      const values = new Set(reads.map(read => read.status === 200 ? read.hash :
        read.status === 404 ? 'missing' : null));
      const initial = item.kind === 'replace' ? hash('seed') : 'missing';
      const unavailable = values.delete(null);
      const [observed] = values;
      const matched = item.calls.find(call => call.hash === observed);
      const applied = matched && matched.status !== 412 && matched.status !== 409;
      let outcome;
      if (values.size > 1) outcome = 'divergent-read-back';
      else if (values.size === 1 && observed !== initial && !applied) outcome = 'unexpected-read-back';
      else if (unavailable) outcome = 'read-unavailable';
      else outcome = applied ? 'applied-without-acknowledgment' : 'not-applied';
      output({kind:'write-outcome-after-heal', key:item.key, outcome,
        matchedStatus:outcome === 'applied-without-acknowledgment' ? matched.status : undefined,
        reads:reads.map(readEvidence)});
    } else {
      const same = reads.every(r => r.status === 200 && r.hash === item.hash);
      const wrong = reads.some(r => (r.status === 200 && r.hash !== item.hash) || r.status === 404);
      output({kind:'acknowledged-after-heal', key:item.key, same, wrong, reads:reads.map(readEvidence)});
    }
  }
  process.exit(0);
}
const work = [];
for (const kind of ['create','replace']) {
  for (let i=0; i < (mode==='baseline' ? 4 : 5); i++) {
    const key = phase + '/' + kind + '/' + i;
    const seed = kind === 'replace' ? await ask(i % 4, 'PUT', key, 'seed') : null;
    if (seed && (seed.status!==200 || !seed.etag)) {
      output({stage:'seed',kind,i,status:seed.status});
      continue;
    }
    work.push({kind,i,key, condition:seed ? {name:'if-match',value:seed.etag} : {name:'if-none-match',value:'*'}});
  }
}
const race = async item => {
  const payloads=ports.map((_,g)=>'round '+item.i+' writer '+g);
  const startedAtMs=Date.now();
  const calls=await Promise.all(payloads.map((payload,writer)=>ask(gateways[writer],'PUT',item.key,payload,item.condition)));
  const wins=calls.flatMap((r,writer)=>r.status===200 ?
    [{gateway:gateways[writer]+1, writer, hash:hash(payloads[writer])}] : []);
  output({kind:item.kind,key:item.key,startedAtMs,endedAtMs:Date.now(),
    calls:calls.map((r,writer)=>({gateway:gateways[writer]+1,status:r.status,code:r.s3Code,hash:hash(payloads[writer])})),wins});
};
if (mode==='fault') {
  // Start ordinary writes before the test supervisor takes a member or link down.
  const pending = Promise.all([race(work[0]),race(work.at(-1))]);
  output({stage:'traffic-start'});
  for (const item of work.slice(1,-1)) await race(item);
  await pending;
} else {
  for (const item of work) await race(item);
}
