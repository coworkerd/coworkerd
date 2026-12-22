// Fixture-only store access. Credentials stay inside the service's secret mount.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { request } from 'node:http';
import { requestShape } from './s3-request.mjs';
const credential = JSON.parse(await readFile('/var/lib/coworkerd-secrets/deploy.json', 'utf8'));
const [action, prefix, host] = process.argv.slice(2);

async function send(key, query = {}, body = '', acceptMissing = false) {
  const method = body ? 'PUT' : 'GET';
  const shape = requestShape(host, method, key, { credential, body, query });
  return new Promise((resolve, reject) => {
    const req = request({ host, port: 8333, method, ...shape, signal: AbortSignal.timeout(10000) }, res => {
      const chunks = [];
      res.on('data', chunk => chunks.push(chunk));
      res.on('error', reject);
      res.on('end', () => {
        const text = Buffer.concat(chunks).toString();
        if (acceptMissing && [200, 404].includes(res.statusCode)) resolve({ status: res.statusCode, body: text });
        else if (res.statusCode === 200) resolve(text);
        else reject(new Error(`${action} fixture: HTTP ${res.statusCode}`));
      });
    });
    req.on('error', reject);
    req.end(body);
  });
}

if (action === 'seed') {
  const key = 'members/legacy-generation/0000000001';
  // Deliberately omit interNodeGeneration: this is a real legacy membership value.
  await send(key, {}, JSON.stringify({ nodeId: 'legacy-generation', epoch: 1, address: 'legacy-generation:8934',
    instance: 'generation-fixture', state: 'active', startedAtUnixMs: Date.now(), writtenAtUnixMs: Date.now() }));
  console.log(JSON.stringify({ key }));
} else if (action === 'get') {
  assert.ok(prefix);
  console.log(JSON.stringify(await send(prefix, {}, '', true)));
} else {
  assert.ok(action === 'list' || action === 'chains' || action === 'sizes');
  const keys = [], records = {};
  const query = { 'list-type': '2', prefix };
  for (;;) {
    const xml = await send('', query);
    if (action === 'sizes') {
      for (const [, entry] of xml.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)) {
        const [, name] = entry.match(/<Key>([^<]+)<\/Key>/);
        records[name] = Number(entry.match(/<Size>(\d+)<\/Size>/)[1]);
      }
    }
    for (const [, name] of xml.matchAll(/<Key>([^<]+)<\/Key>/g)) {
      if (action === 'list' || /\/cut-|\/shards\/\d+\/(?:terms\/|epochs\/|owner$)/.test(name)) keys.push(name);
    }
    if (xml.includes('<IsTruncated>false</IsTruncated>')) break;
    const token = xml.match(/<NextContinuationToken>([^<]+)<\/NextContinuationToken>/)?.[1];
    assert.ok(token && token !== query['continuation-token'], 'incomplete fixture listing');
    query['continuation-token'] = token.replaceAll('&amp;', '&');
  }
  if (action === 'chains') {
    for (const key of keys) {
      if (/\/terms\/[0-9a-f]{8}(\.end)?$/.test(key)) records[key] = JSON.parse(await send(key));
    }
  }
  console.log(JSON.stringify({ keys, records }));
}
