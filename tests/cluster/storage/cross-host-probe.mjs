import { request } from 'node:http';
import { readFile } from 'node:fs/promises';
import { requestShape, hash } from './s3-request.mjs';
const {credential, ports} = JSON.parse(await readFile(process.argv[2]));
const bucket = 'coworkerd-318';
const ask = (gateway, method, key, body, condition) => new Promise((resolve) => {
  const shape = requestShape('rustfs-' + (gateway + 1), method, key, {credential, body, condition, container: bucket});
  const req = request({host:'127.0.0.1', port:ports[gateway], method, path:shape.path, headers:shape.headers,
    signal:AbortSignal.timeout(15000)}, res => {
      const data = [];
      res.on('data',part=>data.push(part));
      res.on('error',()=>resolve({status:0}));
      res.on('end',()=>{const bytes=Buffer.concat(data); resolve({status:res.statusCode, etag:res.headers.etag,hash:hash(bytes),
        s3Code:bytes.toString().match(/<Code>([A-Za-z][A-Za-z0-9]{0,63})<\/Code>/)?.[1]});});
    });
  req.on('error',()=>resolve({status:0}));
  req.end(body);
});
const phase = process.argv[3];
const checkPrior = phase.endsWith('-verify');
const mode = phase === 'baseline' || checkPrior ? phase : 'fault';
const gateways = phase === 'partition-minority' ? [3, 3, 3, 3] :
  phase === 'partition-majority' ? [0, 1, 2, 0] : [0, 1, 2, 3];
const output = x => console.log(JSON.stringify({phase, ...x}));
const prior = checkPrior ? JSON.parse(await readFile(process.argv[4])) : {};
if (phase === 'baseline') {
  const setup = await ask(0, 'PUT', '', '');
  if (setup.status !== 200) {
    output({stage:'bucket', status:setup.status, code:setup.s3Code});
    process.exit(2);
  }
} else if (checkPrior) {
  for (const item of prior) {
    const reads = await Promise.all(ports.map((_,g) => ask(g,'GET',item.key)));
    const same = reads.every(r => r.status === 200 && r.hash === item.hash);
    output({kind:'acknowledged-after-heal', key:item.key, same, reads:reads.map(r=>({status:r.status, hash:r.hash}))});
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
    calls:calls.map((r,writer)=>({gateway:gateways[writer]+1,status:r.status,code:r.s3Code})),wins});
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
