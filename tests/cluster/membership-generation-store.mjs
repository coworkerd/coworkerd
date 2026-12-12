// Fixture-only store access. Credentials stay inside the service's secret mount.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { request } from 'node:http';
import { requestShape } from './s3-request.mjs';
const credential = JSON.parse(await readFile('/var/lib/coworkerd-secrets/deploy.json', 'utf8'));
const [action, prefix] = process.argv.slice(2);
const key = 'members/legacy-generation/00000000000000000001';
const record = {nodeId:'legacy-generation', epoch:'1', address:'legacy-generation:8934',
  instance:'generation-fixture', state:'active', startedAtUnixMs:Date.now(), writtenAtUnixMs:Date.now()};
// Deliberately omit interNodeGeneration: this is a real legacy membership value.
const method = action === 'seed' ? 'PUT' : 'GET';
const body = action === 'seed' ? JSON.stringify(record) : '';
const shape = requestShape('storage', method, action === 'seed' ? key : '', {
  credential, body, ...(action === 'list' ? {query:{'list-type':'2',prefix}} : {}),
});
const result = await new Promise((resolve, reject) => {
  const req = request({host:'storage',port:8333,method,...shape,signal:AbortSignal.timeout(10000)}, res => {
    const chunks=[];res.on('data', chunk=>chunks.push(chunk));res.on('error', reject);
    res.on('end',()=>resolve({status:res.statusCode,body:Buffer.concat(chunks).toString()}));
  });req.on('error',reject);req.end(body);
});
assert.equal(result.status, 200, `${action} membership fixture: HTTP ${result.status}`);
if (action === 'list') {
  const keys = [...result.body.matchAll(/<Key>([^<]+)<\/Key>/g)].map(match=>match[1]).sort();
  console.log(JSON.stringify({keys}));
} else console.log(JSON.stringify({key}));
